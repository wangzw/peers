package relaytest

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/relayaddr"
)

// maxRetryAfter caps the retry_after_ms field at its largest uint32 value.
const maxRetryAfter = time.Duration(1<<32 - 1)

// legRecord is the mutable record of one accepted connection.
type legRecord struct {
	Kind         LegKind
	APIKey       string
	RendezvousID string
}

// leg is the relay's side of one TLS connection. Its write mutex serializes
// the messages sent from different goroutines.
type leg struct {
	conn *tls.Conn
	rec  *legRecord
	wmu  sync.Mutex
}

func (l *leg) send(m *relaypb.ServerMessage) error {
	l.wmu.Lock()
	defer l.wmu.Unlock()
	return relaypb.WriteFrame(l.conn, m)
}

func (l *leg) close() error { return l.conn.Close() }

type registration struct {
	id  string
	leg *leg
}

type join struct {
	id     string
	dial   *leg
	target *registration
	done   chan struct{}
}

type refusal struct {
	reason     relaypb.RefuseReason
	retryAfter time.Duration
}

func (r *Relay) serve(raw net.Conn, rec *legRecord) {
	keepTracked := false
	defer func() {
		if !keepTracked {
			r.untrackConn(raw)
		}
	}()
	r.mu.Lock()
	cfg := r.tlsConfig
	r.mu.Unlock()
	conn := tls.Server(raw, cfg)
	if err := conn.Handshake(); err != nil {
		return
	}
	hello := new(relaypb.ClientHello)
	if err := relaypb.ReadFrame(conn, hello); err != nil {
		return
	}
	kind, apiKey, rendezvousID := helloKind(hello)
	r.setLeg(rec, kind, apiKey, rendezvousID)

	if r.manual {
		keepTracked = true
		select {
		case r.manualLegs <- &Leg{conn: conn, hello: hello}:
		case <-r.done:
			_ = conn.Close()
		}
		return
	}

	l := &leg{conn: conn, rec: rec}
	if hello.GetProtocolVersion() != relaypb.ProtocolVersion {
		r.refuse(l, relaypb.RefuseReason_REFUSE_REASON_PROTOCOL_VERSION, 0)
		return
	}
	if !r.keyAccepted(apiKey) {
		r.refuse(l, relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED, 0)
		return
	}
	if queued, ok := r.takeRefusal(kind); ok {
		r.refuse(l, queued.reason, queued.retryAfter)
		return
	}
	if r.takeStall(kind) {
		<-r.done
		_ = l.close()
		return
	}
	switch kind {
	case KindRegister:
		r.handleRegister(l, hello.GetRegister())
	case KindDial:
		r.handleDial(l, hello.GetDial())
	case KindAccept:
		r.handleAccept(l, hello.GetAccept())
	default:
		_ = l.close()
	}
}

func helloKind(hello *relaypb.ClientHello) (LegKind, string, string) {
	switch request := hello.GetRequest().(type) {
	case *relaypb.ClientHello_Register:
		return KindRegister, hello.GetApiKey(), request.Register.GetRendezvousId()
	case *relaypb.ClientHello_Dial:
		return KindDial, hello.GetApiKey(), request.Dial.GetRendezvousId()
	case *relaypb.ClientHello_Accept:
		return KindAccept, hello.GetApiKey(), ""
	default:
		return KindNone, hello.GetApiKey(), ""
	}
}

func (r *Relay) refuse(l *leg, reason relaypb.RefuseReason, retryAfter time.Duration) {
	refused := &relaypb.Refused{Reason: reason}
	if retryAfter > 0 {
		millis := retryAfter / time.Millisecond
		if millis > maxRetryAfter {
			millis = maxRetryAfter
		}
		refused.RetryAfterMs = uint32(millis)
	}
	_ = l.send(&relaypb.ServerMessage{Message: &relaypb.ServerMessage_Refused{Refused: refused}})
	_ = l.close()
}

func (r *Relay) handleRegister(l *leg, register *relaypb.Register) {
	if err := verifyRegistration(l.conn, register); err != nil {
		r.refuse(l, relaypb.RefuseReason_REFUSE_REASON_BAD_REGISTRATION, 0)
		return
	}
	entry := &registration{id: register.GetRendezvousId(), leg: l}
	r.installRegistration(entry)
	if err := l.send(registeredMessage()); err != nil {
		r.removeRegistration(entry)
		_ = l.close()
		return
	}
	for {
		message := new(relaypb.ClientMessage)
		if err := relaypb.ReadFrame(l.conn, message); err != nil {
			break
		}
		if message.GetPing() == nil {
			break
		}
		if r.pongEnabled() {
			if err := l.send(pongMessage()); err != nil {
				break
			}
		}
	}
	r.removeRegistration(entry)
	_ = l.close()
}

func (r *Relay) installRegistration(reg *registration) {
	r.mu.Lock()
	old := r.registrations[reg.id]
	r.registrations[reg.id] = reg
	r.mu.Unlock()
	if old != nil && old != reg {
		_ = old.leg.send(supersededMessage())
		_ = old.leg.close()
	}
}

func (r *Relay) removeRegistration(reg *registration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.registrations[reg.id] == reg {
		delete(r.registrations, reg.id)
	}
}

func (r *Relay) handleDial(l *leg, dial *relaypb.Dial) {
	r.mu.Lock()
	target := r.registrations[dial.GetRendezvousId()]
	r.mu.Unlock()
	if target == nil {
		r.refuse(l, relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED, 0)
		return
	}
	var id [16]byte
	_, _ = rand.Read(id[:])
	pending := &join{id: string(id[:]), dial: l, target: target, done: make(chan struct{})}
	r.mu.Lock()
	r.joins[pending.id] = pending
	r.mu.Unlock()
	if err := target.leg.send(joinOfferMessage(id[:])); err != nil {
		r.removeJoin(pending.id)
		_ = l.close()
		return
	}
	select {
	case <-pending.done:
	case <-r.done:
		_ = l.close()
	}
}

func (r *Relay) handleAccept(l *leg, accept *relaypb.Accept) {
	id := string(accept.GetJoinId())
	r.mu.Lock()
	pending := r.joins[id]
	if pending != nil {
		delete(r.joins, id)
	}
	r.mu.Unlock()
	if pending == nil {
		r.refuse(l, relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED, 0)
		return
	}
	r.setLegID(l.rec, pending.target.id)
	if err := pending.dial.send(joinedMessage()); err != nil {
		_ = l.close()
		close(pending.done)
		return
	}
	if err := l.send(joinedMessage()); err != nil {
		_ = l.close()
		close(pending.done)
		return
	}
	close(pending.done)
	splice(pending.dial, l)
}

func (r *Relay) removeJoin(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.joins, id)
}

func splice(a, b *leg) {
	var once sync.Once
	closeBoth := func() {
		once.Do(func() {
			_ = a.close()
			_ = b.close()
		})
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = io.Copy(a.conn, b.conn)
		closeBoth()
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(b.conn, a.conn)
		closeBoth()
	}()
	wg.Wait()
}

// verifyRegistration checks the rendezvous id and the signature over the
// registration statement bound to this leg's keying material.
func verifyRegistration(conn *tls.Conn, register *relaypb.Register) error {
	if register == nil {
		return errors.New("the ClientHello carries no Register request")
	}
	if len(register.GetPublicKey()) != ed25519.PublicKeySize {
		return fmt.Errorf("public key is %d bytes, want %d", len(register.GetPublicKey()), ed25519.PublicKeySize)
	}
	der, err := x509.MarshalPKIXPublicKey(ed25519.PublicKey(register.GetPublicKey()))
	if err != nil {
		return fmt.Errorf("encode the public key: %w", err)
	}
	fingerprint := sha256.Sum256(der)
	wantID, err := relayaddr.ID(register.GetRelayAddress(), fingerprint)
	if err != nil {
		return fmt.Errorf("derive the rendezvous id: %w", err)
	}
	if register.GetRendezvousId() != wantID {
		return fmt.Errorf("rendezvous id %q is not the one derived for the key", register.GetRendezvousId())
	}
	state := conn.ConnectionState()
	exported, err := state.ExportKeyingMaterial(relaypb.ExporterLabel, nil, relaypb.ExporterLength)
	if err != nil {
		return fmt.Errorf("export keying material: %w", err)
	}
	statement := relaypb.RegistrationStatement(exported, register.GetRelayAddress(), register.GetRendezvousId())
	if !ed25519.Verify(ed25519.PublicKey(register.GetPublicKey()), statement, register.GetSignature()) {
		return errors.New("the registration signature does not verify")
	}
	return nil
}

func registeredMessage() *relaypb.ServerMessage {
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Registered{Registered: &relaypb.Registered{}}}
}

func pongMessage() *relaypb.ServerMessage {
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Pong{Pong: &relaypb.Pong{}}}
}

func joinedMessage() *relaypb.ServerMessage {
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Joined{Joined: &relaypb.Joined{}}}
}

func supersededMessage() *relaypb.ServerMessage {
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Superseded{Superseded: &relaypb.Superseded{}}}
}

func joinOfferMessage(id []byte) *relaypb.ServerMessage {
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_JoinOffer{JoinOffer: &relaypb.JoinOffer{JoinId: id}}}
}

// Leg is one connection handed to the test in manual mode.
type Leg struct {
	conn  *tls.Conn
	hello *relaypb.ClientHello
	wmu   sync.Mutex
}

// Hello returns the ClientHello the leg sent.
func (l *Leg) Hello() *relaypb.ClientHello { return l.hello }

// VerifyRegistration checks the leg's Register request the way the automatic
// mode does. It returns an error when the leg is not a registration leg or the
// registration does not verify.
func (l *Leg) VerifyRegistration() error {
	if l.hello.GetRegister() == nil {
		return errors.New("the leg is not a registration leg")
	}
	return verifyRegistration(l.conn, l.hello.GetRegister())
}

// Send writes one answer to the leg.
func (l *Leg) Send(m *relaypb.ServerMessage) error {
	l.wmu.Lock()
	defer l.wmu.Unlock()
	return relaypb.WriteFrame(l.conn, m)
}

// Recv reads the next client message, failing t when the read fails.
func (l *Leg) Recv(t testing.TB) *relaypb.ClientMessage {
	t.Helper()
	message := new(relaypb.ClientMessage)
	if err := relaypb.ReadFrame(l.conn, message); err != nil {
		t.Fatalf("relaytest: read a client message: %v", err)
	}
	return message
}

// Conn returns the TLS connection, for the raw bytes after Joined.
func (l *Leg) Conn() net.Conn { return l.conn }

// Close closes the leg.
func (l *Leg) Close() { _ = l.conn.Close() }
