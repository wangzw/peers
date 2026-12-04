package node

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relayaddr"
)

const (
	// relayClientDefaultBound bounds one open when the caller states none.
	relayClientDefaultBound = 15 * time.Second
	// relayClientWriteBound bounds one write to a relay.
	relayClientWriteBound = 5 * time.Second
	// relayClientChunk is the buffer a pump and a raw read use.
	relayClientChunk = 32 << 10
)

// RelayClientOpenSpec describes one leg the scripted relay client opens.
type RelayClientOpenSpec struct {
	// Identity names the Ed25519 identity a Register uses; it is ignored for
	// every other kind.
	Identity string
	// Addr is the relay's host:port.
	Addr string
	// Fingerprint pins the SPKI fingerprint of the relay's leaf; empty trusts
	// any certificate.
	Fingerprint string
	// Kind is "register", "dial", "accept" or "none".
	Kind string
	// APIKey is the relay API key sent in ClientHello; empty sends none.
	APIKey string
	// ClaimedID is the rendezvous id a Register claims instead of the one
	// derived from the identity; empty derives it.
	ClaimedID string
	// DialID is the rendezvous id a Dial names.
	DialID string
	// JoinID is the join id an Accept answers.
	JoinID []byte
	// AutoAccept answers every JoinOffer on a registration leg with an Accept
	// leg.
	AutoAccept bool
	// PingInterval sends a Ping at that interval while the leg is registered;
	// zero sends none.
	PingInterval time.Duration
	// Bound bounds the whole open; zero uses 15 seconds.
	Bound time.Duration
}

// RelayClientAnswer is the first protocol answer read on a leg.
type RelayClientAnswer struct {
	// Kind is "registered", "refused", "joined", "closed" or "none".
	Kind string
	// Reason is the refusal reason name, for "refused".
	Reason string
	// RetryAfter is the refusal's retry_after_ms, for "refused".
	RetryAfter time.Duration
	// At is when the answer arrived or, for "none", when the bound expired.
	At time.Time
}

// RelayClientOpenResult reports one opened leg.
type RelayClientOpenResult struct {
	// Leg is the leg identifier.
	Leg string
	// Fingerprint is the SPKI fingerprint of the certificate the relay
	// presented.
	Fingerprint string
	// Answer is the first protocol answer.
	Answer RelayClientAnswer
}

// RelayClientEvent is one message a registered leg received after the first
// answer.
type RelayClientEvent struct {
	// Kind is "join_offer", "superseded" or "pong".
	Kind string
	// JoinID is the join id of a "join_offer".
	JoinID []byte
	// At is when the message arrived.
	At time.Time
	// AcceptLeg is the leg opened to answer a "join_offer"; empty when
	// AutoAccept was off or the answer failed.
	AcceptLeg string
	// AcceptAt is when that accept leg joined.
	AcceptAt time.Time
	// AcceptErr is why no accept leg was opened or joined.
	AcceptErr string
}

// RelayClientEventsResult reports a leg's events and its closure.
type RelayClientEventsResult struct {
	// Events are the messages received after the first answer, in order.
	Events []RelayClientEvent
	// Closed reports whether the leg has closed.
	Closed bool
	// ClosedAt is when the leg closed; zero while it is open.
	ClosedAt time.Time
}

// RelayClientStats reports the bytes a leg wrote and read with the first and
// last time of each direction.
type RelayClientStats struct {
	// BytesWritten is the number of bytes written on the leg.
	BytesWritten int64
	// BytesRead is the number of bytes read on the leg.
	BytesRead int64
	// FirstWrite and LastWrite bound the writes; zero when none happened.
	FirstWrite, LastWrite time.Time
	// FirstRead and LastRead bound the reads; zero when none happened.
	FirstRead, LastRead time.Time
}

type relayClientIdentity struct {
	pub         ed25519.PublicKey
	priv        ed25519.PrivateKey
	fp          [32]byte
	fingerprint string
}

type relayClientLeg struct {
	agent         *Agent
	id            string
	conn          *tls.Conn
	spec          RelayClientOpenSpec
	identity      *relayClientIdentity
	canonicalAddr string
	rendezvousID  string

	writeMu  sync.Mutex
	pingOne  sync.Once
	closeOne sync.Once
	done     chan struct{}
	first    chan RelayClientAnswer

	mu           sync.Mutex
	answered     bool
	events       []*RelayClientEvent
	closedAt     time.Time
	bytesWritten int64
	bytesRead    int64
	firstWrite   time.Time
	lastWrite    time.Time
	firstRead    time.Time
	lastRead     time.Time
}

// RelayClientIdentity creates or returns a named Ed25519 identity on the node
// and returns the hexadecimal fingerprint of its public key.
func (a *Agent) RelayClientIdentity(name string) (string, error) {
	var fingerprint string
	err := Guard(func() { fingerprint = a.relayClientIdentity(name).fingerprint })
	if err != nil {
		return "", err
	}
	return fingerprint, nil
}

func (a *Agent) relayClientIdentity(name string) *relayClientIdentity {
	if name == "" {
		a.tb.Fatalf("node: a relay client identity needs a name")
	}
	a.mu.Lock()
	existing := a.relayClientIdentities[name]
	a.mu.Unlock()
	if existing != nil {
		return existing
	}

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		a.tb.Fatalf("node: generating a relay client identity: %v", err)
	}
	fp, fingerprint, err := relayClientFingerprint(pub)
	if err != nil {
		a.tb.Fatalf("node: fingerprinting a relay client identity: %v", err)
	}
	identity := &relayClientIdentity{pub: pub, priv: priv, fp: fp, fingerprint: fingerprint}

	a.mu.Lock()
	if a.relayClientIdentities == nil {
		a.mu.Unlock()
		a.tb.Fatalf("node: the relay client is closed")
	}
	if existing := a.relayClientIdentities[name]; existing != nil {
		a.mu.Unlock()
		return existing
	}
	a.relayClientIdentities[name] = identity
	a.mu.Unlock()
	return identity
}

// RelayClientOpen opens one leg to a relay and reports its first answer.
func (a *Agent) RelayClientOpen(spec RelayClientOpenSpec) (RelayClientOpenResult, error) {
	var result RelayClientOpenResult
	err := Guard(func() { result = a.openRelayClientLeg(spec) })
	if err != nil {
		return RelayClientOpenResult{}, err
	}
	return result, nil
}

func (a *Agent) openRelayClientLeg(spec RelayClientOpenSpec) RelayClientOpenResult {
	if spec.Addr == "" {
		a.tb.Fatalf("node: a relay client leg needs an address")
	}
	switch spec.Kind {
	case "none", "register", "dial", "accept":
	default:
		a.tb.Fatalf("node: unknown relay client leg kind %q", spec.Kind)
	}
	canonical, err := relayaddr.Canonical(spec.Addr)
	if err != nil {
		a.tb.Fatalf("node: relay address %q: %v", spec.Addr, err)
	}

	var identity *relayClientIdentity
	rendezvousID := ""
	if spec.Kind == "register" {
		identity = a.relayClientIdentity(spec.Identity)
		if spec.ClaimedID != "" {
			rendezvousID = spec.ClaimedID
		} else {
			id, err := relayaddr.ID(canonical, identity.fp)
			if err != nil {
				a.tb.Fatalf("node: deriving the rendezvous id at %s: %v", canonical, err)
			}
			rendezvousID = id
		}
	}

	bound := spec.Bound
	if bound <= 0 {
		bound = relayClientDefaultBound
	}
	deadline := time.Now().Add(bound)

	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	raw, err := a.dial(ctx, "tcp", spec.Addr)
	cancel()
	if err != nil {
		return RelayClientOpenResult{Answer: RelayClientAnswer{Kind: "none", At: time.Now()}}
	}
	if err := raw.SetDeadline(deadline); err != nil {
		_ = raw.Close()
		return RelayClientOpenResult{Answer: RelayClientAnswer{Kind: "none", At: time.Now()}}
	}
	conn := tls.Client(raw, relayClientTLSConfig(spec.Fingerprint))
	if err := conn.Handshake(); err != nil {
		_ = conn.Close()
		return RelayClientOpenResult{Answer: RelayClientAnswer{Kind: "none", At: time.Now()}}
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		a.tb.Fatalf("node: clearing the relay client deadline: %v", err)
	}
	fingerprint := ""
	if certificates := conn.ConnectionState().PeerCertificates; len(certificates) > 0 {
		fingerprint = relayProbeSPKIFingerprint(certificates[0])
	}

	leg := &relayClientLeg{
		agent:         a,
		conn:          conn,
		spec:          spec,
		identity:      identity,
		canonicalAddr: canonical,
		rendezvousID:  rendezvousID,
		done:          make(chan struct{}),
		first:         make(chan RelayClientAnswer, 1),
	}
	if !a.addRelayClientLeg(leg) {
		_ = conn.Close()
		a.tb.Fatalf("node: the relay client is closed")
	}

	go leg.serve()

	result := RelayClientOpenResult{Leg: leg.id, Fingerprint: fingerprint}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		result.Answer = RelayClientAnswer{Kind: "none", At: time.Now()}
		return result
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case answer := <-leg.first:
		result.Answer = answer
	case <-timer.C:
		select {
		case answer := <-leg.first:
			result.Answer = answer
		default:
			result.Answer = RelayClientAnswer{Kind: "none", At: time.Now()}
		}
	}
	return result
}

// RelayClientEvents returns the messages a leg received after its first answer
// and reports whether it has closed.
func (a *Agent) RelayClientEvents(leg string) (RelayClientEventsResult, error) {
	var result RelayClientEventsResult
	err := Guard(func() { result = a.relayClientLeg(leg).eventsResult() })
	if err != nil {
		return RelayClientEventsResult{}, err
	}
	return result, nil
}

// RelayClientPump writes bytes at full speed on a joined leg for duration. A
// non-positive duration writes nothing.
func (a *Agent) RelayClientPump(leg string, duration time.Duration) error {
	return Guard(func() { a.relayClientPump(leg, duration) })
}

func (a *Agent) relayClientPump(id string, duration time.Duration) {
	target := a.relayClientLeg(id)
	if duration <= 0 {
		return
	}
	buffer := make([]byte, relayClientChunk)
	deadline := time.Now().Add(duration)
	for time.Now().Before(deadline) {
		n, err := target.writeBytes(buffer)
		if n > 0 {
			target.recordWrite(n)
		}
		if err != nil {
			return
		}
	}
}

// RelayClientStats reports the bytes a leg wrote and read with their first and
// last times.
func (a *Agent) RelayClientStats(leg string) (RelayClientStats, error) {
	var stats RelayClientStats
	err := Guard(func() { stats = a.relayClientLeg(leg).stats() })
	if err != nil {
		return RelayClientStats{}, err
	}
	return stats, nil
}

// RelayClientClose closes a leg. It is idempotent, and the leg stays readable
// until the agent stops.
func (a *Agent) RelayClientClose(leg string) error {
	return Guard(func() { a.relayClientLeg(leg).finish() })
}

func (a *Agent) addRelayClientLeg(leg *relayClientLeg) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.relayClientLegs == nil {
		return false
	}
	a.relayClientLegSeq++
	leg.id = "rc" + strconv.Itoa(a.relayClientLegSeq)
	a.relayClientLegs[leg.id] = leg
	return true
}

func (a *Agent) relayClientLeg(id string) *relayClientLeg {
	a.mu.Lock()
	leg := a.relayClientLegs[id]
	a.mu.Unlock()
	if leg == nil {
		a.tb.Fatalf("node: unknown relay client leg %q", id)
	}
	return leg
}

func (l *relayClientLeg) serve() {
	hello, err := l.hello()
	if err != nil {
		l.deliver(RelayClientAnswer{Kind: "closed", At: time.Now()})
		l.finish()
		return
	}
	if hello == nil {
		l.deliver(RelayClientAnswer{Kind: "none", At: time.Now()})
		l.readRaw()
		l.finish()
		return
	}
	if err := l.writeFrame(hello); err != nil {
		l.deliver(RelayClientAnswer{Kind: "closed", At: time.Now()})
		l.finish()
		return
	}
	if l.spec.Kind == "register" {
		l.serveRegister()
		return
	}
	l.serveJoin()
}

func (l *relayClientLeg) hello() (*relaypb.ClientHello, error) {
	switch l.spec.Kind {
	case "none":
		return nil, nil
	case "register":
		state := l.conn.ConnectionState()
		exported, err := state.ExportKeyingMaterial(relaypb.ExporterLabel, nil, relaypb.ExporterLength)
		if err != nil {
			return nil, fmt.Errorf("exporting the registration keying material: %w", err)
		}
		statement := relaypb.RegistrationStatement(exported, l.canonicalAddr, l.rendezvousID)
		return &relaypb.ClientHello{
			ProtocolVersion: relaypb.ProtocolVersion,
			ApiKey:          l.spec.APIKey,
			Request: &relaypb.ClientHello_Register{Register: &relaypb.Register{
				PublicKey:    l.identity.pub,
				RelayAddress: l.canonicalAddr,
				RendezvousId: l.rendezvousID,
				Signature:    ed25519.Sign(l.identity.priv, statement),
			}},
		}, nil
	case "dial":
		return &relaypb.ClientHello{
			ProtocolVersion: relaypb.ProtocolVersion,
			ApiKey:          l.spec.APIKey,
			Request:         &relaypb.ClientHello_Dial{Dial: &relaypb.Dial{RendezvousId: l.spec.DialID}},
		}, nil
	default:
		return &relaypb.ClientHello{
			ProtocolVersion: relaypb.ProtocolVersion,
			ApiKey:          l.spec.APIKey,
			Request:         &relaypb.ClientHello_Accept{Accept: &relaypb.Accept{JoinId: l.spec.JoinID}},
		}, nil
	}
}

func (l *relayClientLeg) serveRegister() {
	for {
		message := &relaypb.ServerMessage{}
		if err := relaypb.ReadFrame(l.conn, message); err != nil {
			l.deliver(RelayClientAnswer{Kind: "closed", At: time.Now()})
			l.finish()
			return
		}
		switch {
		case message.GetRegistered() != nil:
			l.deliver(RelayClientAnswer{Kind: "registered", At: time.Now()})
			l.startPing()
		case message.GetRefused() != nil:
			l.deliver(refusedAnswer(message.GetRefused()))
			l.finish()
			return
		case message.GetJoinOffer() != nil:
			l.recordJoinOffer(message.GetJoinOffer().GetJoinId())
		case message.GetSuperseded() != nil:
			l.recordEvent("superseded")
		case message.GetPong() != nil:
			l.recordEvent("pong")
		}
	}
}

func (l *relayClientLeg) serveJoin() {
	for {
		message := &relaypb.ServerMessage{}
		if err := relaypb.ReadFrame(l.conn, message); err != nil {
			l.deliver(RelayClientAnswer{Kind: "closed", At: time.Now()})
			l.finish()
			return
		}
		switch {
		case message.GetJoined() != nil:
			l.deliver(RelayClientAnswer{Kind: "joined", At: time.Now()})
			l.readRaw()
			l.finish()
			return
		case message.GetRefused() != nil:
			l.deliver(refusedAnswer(message.GetRefused()))
			l.finish()
			return
		}
	}
}

func refusedAnswer(refused *relaypb.Refused) RelayClientAnswer {
	return RelayClientAnswer{
		Kind:       "refused",
		Reason:     refused.GetReason().String(),
		RetryAfter: time.Duration(refused.GetRetryAfterMs()) * time.Millisecond,
		At:         time.Now(),
	}
}

func (l *relayClientLeg) readRaw() {
	buffer := make([]byte, relayClientChunk)
	for {
		n, err := l.conn.Read(buffer)
		if n > 0 {
			l.recordRead(n)
		}
		if err != nil {
			return
		}
	}
}

func (l *relayClientLeg) startPing() {
	if l.spec.PingInterval <= 0 {
		return
	}
	l.pingOne.Do(func() {
		go func() {
			ticker := time.NewTicker(l.spec.PingInterval)
			defer ticker.Stop()
			for {
				select {
				case <-l.done:
					return
				case <-ticker.C:
					ping := &relaypb.ClientMessage{Message: &relaypb.ClientMessage_Ping{Ping: &relaypb.Ping{}}}
					if err := l.writeFrame(ping); err != nil {
						return
					}
				}
			}
		}()
	})
}

func (l *relayClientLeg) recordJoinOffer(joinID []byte) {
	event := &RelayClientEvent{
		Kind:   "join_offer",
		JoinID: append([]byte(nil), joinID...),
		At:     time.Now(),
	}
	l.mu.Lock()
	l.events = append(l.events, event)
	l.mu.Unlock()
	if l.spec.AutoAccept {
		go l.autoAccept(event)
	}
}

func (l *relayClientLeg) autoAccept(event *RelayClientEvent) {
	joinID := append([]byte(nil), event.JoinID...)
	var result RelayClientOpenResult
	err := Guard(func() {
		result = l.agent.openRelayClientLeg(RelayClientOpenSpec{
			Addr:        l.spec.Addr,
			Fingerprint: l.spec.Fingerprint,
			Kind:        "accept",
			APIKey:      l.spec.APIKey,
			JoinID:      joinID,
			Bound:       l.spec.Bound,
		})
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		event.AcceptErr = err.Error()
		return
	}
	event.AcceptLeg = result.Leg
	event.AcceptAt = result.Answer.At
	if result.Answer.Kind != "joined" {
		event.AcceptErr = "the accept leg answered " + result.Answer.Kind
	}
}

func (l *relayClientLeg) recordEvent(kind string) {
	event := &RelayClientEvent{Kind: kind, At: time.Now()}
	l.mu.Lock()
	l.events = append(l.events, event)
	l.mu.Unlock()
}

func (l *relayClientLeg) deliver(answer RelayClientAnswer) {
	l.mu.Lock()
	if l.answered {
		l.mu.Unlock()
		return
	}
	l.answered = true
	l.mu.Unlock()
	select {
	case l.first <- answer:
	default:
	}
}

func (l *relayClientLeg) finish() {
	l.mu.Lock()
	if l.closedAt.IsZero() {
		l.closedAt = time.Now()
	}
	l.mu.Unlock()
	l.closeOne.Do(func() {
		close(l.done)
		_ = l.conn.Close()
	})
}

func (l *relayClientLeg) writeFrame(message proto.Message) error {
	l.writeMu.Lock()
	defer l.writeMu.Unlock()
	if err := l.conn.SetWriteDeadline(time.Now().Add(relayClientWriteBound)); err != nil {
		return err
	}
	err := relaypb.WriteFrame(l.conn, message)
	_ = l.conn.SetWriteDeadline(time.Time{})
	return err
}

func (l *relayClientLeg) writeBytes(buffer []byte) (int, error) {
	l.writeMu.Lock()
	defer l.writeMu.Unlock()
	if err := l.conn.SetWriteDeadline(time.Now().Add(relayClientWriteBound)); err != nil {
		return 0, err
	}
	return l.conn.Write(buffer)
}

func (l *relayClientLeg) recordWrite(n int) {
	now := time.Now()
	l.mu.Lock()
	if l.firstWrite.IsZero() {
		l.firstWrite = now
	}
	l.lastWrite = now
	l.bytesWritten += int64(n)
	l.mu.Unlock()
}

func (l *relayClientLeg) recordRead(n int) {
	now := time.Now()
	l.mu.Lock()
	if l.firstRead.IsZero() {
		l.firstRead = now
	}
	l.lastRead = now
	l.bytesRead += int64(n)
	l.mu.Unlock()
}

func (l *relayClientLeg) stats() RelayClientStats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return RelayClientStats{
		BytesWritten: l.bytesWritten,
		BytesRead:    l.bytesRead,
		FirstWrite:   l.firstWrite,
		LastWrite:    l.lastWrite,
		FirstRead:    l.firstRead,
		LastRead:     l.lastRead,
	}
}

func (l *relayClientLeg) eventsResult() RelayClientEventsResult {
	l.mu.Lock()
	defer l.mu.Unlock()
	events := make([]RelayClientEvent, 0, len(l.events))
	for _, event := range l.events {
		events = append(events, RelayClientEvent{
			Kind:      event.Kind,
			JoinID:    append([]byte(nil), event.JoinID...),
			At:        event.At,
			AcceptLeg: event.AcceptLeg,
			AcceptAt:  event.AcceptAt,
			AcceptErr: event.AcceptErr,
		})
	}
	return RelayClientEventsResult{
		Events:   events,
		Closed:   !l.closedAt.IsZero(),
		ClosedAt: l.closedAt,
	}
}

func relayClientTLSConfig(pin string) *tls.Config {
	config := &tls.Config{
		MinVersion: tls.VersionTLS13,
		NextProtos: []string{relaypb.ALPN},
		// A pin replaces chain verification; without one any certificate is
		// trusted, which serves a test relay that presents its own.
		InsecureSkipVerify: true,
	}
	if pin == "" {
		return config
	}
	config.VerifyPeerCertificate = func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		if len(rawCerts) == 0 {
			return errors.New("relay presented no certificate")
		}
		leaf, err := x509.ParseCertificate(rawCerts[0])
		if err != nil {
			return fmt.Errorf("parsing the relay certificate: %w", err)
		}
		if got := relayProbeSPKIFingerprint(leaf); !strings.EqualFold(got, pin) {
			return fmt.Errorf("relay certificate fingerprint %s does not match the pin %s", got, pin)
		}
		return nil
	}
	return config
}

func relayClientFingerprint(pub ed25519.PublicKey) ([32]byte, string, error) {
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return [32]byte{}, "", err
	}
	sum := sha256.Sum256(der)
	return sum, hex.EncodeToString(sum[:]), nil
}
