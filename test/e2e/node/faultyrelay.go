package node

import (
	"crypto/rand"
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
)

// FaultyRelaySpec describes one faulty relay to start.
type FaultyRelaySpec struct {
	// Listen is the TCP address to accept connections on.
	Listen string
	// Cert is the certificate every connection is presented.
	Cert tls.Certificate
	// LogPath receives one line per accepted connection; empty writes no log.
	LogPath string
}

// FaultyRelayControl is one control applied to a running faulty relay.
type FaultyRelayControl struct {
	// Op names the control: join_to, tamper, refuse, close_at_accept,
	// supersede or registered.
	Op string
	// DialID and TargetID are the ids of a join_to rule.
	DialID, TargetID string
	// Offset is the tamper offset; a negative value turns tampering off.
	Offset int64
	// Kind is the leg kind a refuse rule applies to.
	Kind string
	// Reason is the refusal reason.
	Reason int32
	// RetryAfter is the wait a refusal states.
	RetryAfter time.Duration
	// On turns close_at_accept on or off.
	On bool
	// ID names the registration supersede and registered act on.
	ID string
}

// FaultyRelayLeg is one connection the faulty relay accepted.
type FaultyRelayLeg struct {
	// At is the TCP accept time.
	At time.Time
	// Remote is the peer's address.
	Remote string
	// Kind is "none", "register", "dial" or "accept".
	Kind string
	// APIKey is the relay API key the ClientHello carried.
	APIKey string
	// RendezvousID is the id a Register or Dial named.
	RendezvousID string
	// Answer is what the relay answered: "registered", "joined", "join offered",
	// a RefuseReason name, "closed" or "closed at accept".
	Answer string
}

// FaultyRelay is a relay that misbehaves on demand. By default it trusts every
// key, verifies no registration and joins a dial to the dialed id's current
// registration.
type FaultyRelay struct {
	listener net.Listener
	logFile  *os.File

	mu            sync.Mutex
	closed        bool
	legs          []*faultyLeg
	registrations map[string]*faultyLeg
	joins         map[[16]byte]*faultyJoin
	joinTo        map[string]string
	refusals      map[string]faultyRefusal
	closeAtAccept bool
	tamper        int64

	done chan struct{}
	wg   sync.WaitGroup

	logMu sync.Mutex
}

type faultyLeg struct {
	conn *tls.Conn

	writeMu sync.Mutex
	logOnce sync.Once

	// Guarded by FaultyRelay.mu.
	at           time.Time
	remote       string
	kind         string
	apiKey       string
	rendezvousID string
	answer       string
}

type faultyJoin struct {
	dial   *faultyLeg
	target *faultyLeg
	accept *faultyLeg

	// dialData carries what the dialer sends while the join is pending; the
	// reader closes it when the dialer ends. dialClosed is closed when the
	// dialer's side ended before the join was accepted.
	dialData   chan []byte
	dialClosed chan struct{}
	stop       chan struct{}

	done   chan struct{}
	ok     bool
	tamper int64
}

type faultyRefusal struct {
	reason     relaypb.RefuseReason
	retryAfter time.Duration
}

// acceptJoinedHook, when set, runs in serveAccept after it writes Joined to the
// dial leg and before it records the accept leg. Tests use it to hold the
// accept side at that point; a nil hook is the default and changes nothing.
var acceptJoinedHook struct {
	sync.Mutex
	fn func()
}

func setAcceptJoinedHook(fn func()) {
	acceptJoinedHook.Lock()
	acceptJoinedHook.fn = fn
	acceptJoinedHook.Unlock()
}

func runAcceptJoinedHook() {
	acceptJoinedHook.Lock()
	fn := acceptJoinedHook.fn
	acceptJoinedHook.Unlock()
	if fn != nil {
		fn()
	}
}

// StartFaultyRelay starts a faulty relay that serves TLS 1.3 with the relay
// protocol and closes every connection when Close is called.
func StartFaultyRelay(spec FaultyRelaySpec) (*FaultyRelay, error) {
	listener, err := net.Listen("tcp", spec.Listen)
	if err != nil {
		return nil, fmt.Errorf("node: faulty relay: listen on %s: %w", spec.Listen, err)
	}
	f := &FaultyRelay{
		listener:      listener,
		registrations: map[string]*faultyLeg{},
		joins:         map[[16]byte]*faultyJoin{},
		joinTo:        map[string]string{},
		refusals:      map[string]faultyRefusal{},
		tamper:        -1,
		done:          make(chan struct{}),
	}
	if spec.LogPath != "" {
		file, err := os.OpenFile(spec.LogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			_ = listener.Close()
			return nil, fmt.Errorf("node: faulty relay: opening log %s: %w", spec.LogPath, err)
		}
		f.logFile = file
	}
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		f.acceptLoop(spec.Cert)
	}()
	return f, nil
}

// Addr returns the address the faulty relay listens on.
func (f *FaultyRelay) Addr() string {
	return f.listener.Addr().String()
}

func (f *FaultyRelay) acceptLoop(cert tls.Certificate) {
	config := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{relaypb.ALPN},
	}
	for {
		conn, err := f.listener.Accept()
		if err != nil {
			return
		}
		leg := &faultyLeg{conn: tls.Server(conn, config), at: time.Now(), remote: conn.RemoteAddr().String(), kind: "none"}

		f.mu.Lock()
		if f.closed {
			f.mu.Unlock()
			_ = conn.Close()
			continue
		}
		closeAtAccept := f.closeAtAccept
		f.legs = append(f.legs, leg)
		if !closeAtAccept {
			f.wg.Add(1)
		}
		f.mu.Unlock()

		if closeAtAccept {
			f.setAnswer(leg, "closed at accept")
			_ = conn.Close()
			f.endLeg(leg, "closed at accept")
			continue
		}
		go func() {
			defer f.wg.Done()
			f.serve(leg)
		}()
	}
}

func (f *FaultyRelay) serve(leg *faultyLeg) {
	if err := leg.conn.Handshake(); err != nil {
		_ = leg.conn.Close()
		f.endLeg(leg, "closed")
		return
	}
	var hello relaypb.ClientHello
	if err := relaypb.ReadFrame(leg.conn, &hello); err != nil {
		_ = leg.conn.Close()
		f.endLeg(leg, "closed")
		return
	}

	kind, apiKey, rendezvousID := helloKind(&hello)
	f.mu.Lock()
	leg.kind = kind
	leg.apiKey = apiKey
	leg.rendezvousID = rendezvousID
	refusal, refused := f.refusals[kind]
	f.mu.Unlock()

	if refused {
		f.setAnswer(leg, refusal.reason.String())
		f.refuseLeg(leg, refusal)
		_ = leg.conn.Close()
		f.endLeg(leg, "")
		return
	}

	switch kind {
	case "register":
		f.serveRegister(leg, &hello)
	case "dial":
		f.serveDial(leg, &hello)
	case "accept":
		f.serveAccept(leg, &hello)
	default:
		_ = leg.conn.Close()
		f.endLeg(leg, "closed")
	}
}

func (f *FaultyRelay) serveRegister(leg *faultyLeg, hello *relaypb.ClientHello) {
	id := hello.GetRegister().GetRendezvousId()

	f.mu.Lock()
	old := f.registrations[id]
	f.registrations[id] = leg
	f.mu.Unlock()

	if err := leg.writeMessage(registeredMessage()); err != nil {
		f.forgetRegistration(id, leg)
		_ = leg.conn.Close()
		f.endLeg(leg, "closed")
		return
	}
	f.setAnswer(leg, "registered")

	if old != nil && old != leg {
		_ = old.conn.Close()
	}

	for {
		var message relaypb.ClientMessage
		if err := relaypb.ReadFrame(leg.conn, &message); err != nil {
			break
		}
		if _, ok := message.GetMessage().(*relaypb.ClientMessage_Ping); ok {
			if err := leg.writeMessage(pongMessage()); err != nil {
				break
			}
		}
	}

	f.forgetRegistration(id, leg)
	_ = leg.conn.Close()
	f.endLeg(leg, "closed")
}

func (f *FaultyRelay) serveDial(leg *faultyLeg, hello *relaypb.ClientHello) {
	dialed := hello.GetDial().GetRendezvousId()

	f.mu.Lock()
	target := dialed
	if mapped, ok := f.joinTo[dialed]; ok {
		target = mapped
	}
	targetLeg := f.registrations[target]
	if targetLeg == nil {
		f.mu.Unlock()
		f.refuseLeg(leg, faultyRefusal{reason: relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED})
		f.setAnswer(leg, relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED.String())
		_ = leg.conn.Close()
		f.endLeg(leg, "")
		return
	}
	joinID, err := randomJoinID()
	if err != nil {
		f.mu.Unlock()
		_ = leg.conn.Close()
		f.endLeg(leg, "closed")
		return
	}
	join := &faultyJoin{
		dial:       leg,
		target:     targetLeg,
		dialData:   make(chan []byte, 1),
		dialClosed: make(chan struct{}),
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
	}
	f.joins[joinID] = join
	f.mu.Unlock()

	f.setAnswer(targetLeg, "join offered")
	if err := targetLeg.writeMessage(joinOfferMessage(joinID)); err != nil {
		close(join.stop)
		f.mu.Lock()
		if f.joins[joinID] == join {
			delete(f.joins, joinID)
		}
		join.ok = false
		f.mu.Unlock()
		close(join.done)
		_ = leg.conn.Close()
		f.endLeg(leg, "closed")
		return
	}

	// A dial leg that has not joined yet sends nothing but its ClientHello, so
	// a read that ends before the join was accepted means the dialer gave up.
	go f.readDialLeg(join)

	select {
	case <-join.done:
	case <-f.done:
		close(join.stop)
		_ = leg.conn.Close()
		f.endLeg(leg, "closed")
		return
	case <-join.dialClosed:
		f.mu.Lock()
		accepted := join.ok
		if !accepted && f.joins[joinID] == join {
			delete(f.joins, joinID)
		}
		f.mu.Unlock()
		if !accepted {
			close(join.stop)
			f.setAnswer(leg, "closed")
			_ = leg.conn.Close()
			f.endLeg(leg, "closed")
			return
		}
		// The accept leg records itself after its Joined messages; wait for
		// serveAccept or abortJoin to close join.done, so the join's fields are
		// stable before they are read.
		select {
		case <-join.done:
		case <-f.done:
			close(join.stop)
			_ = leg.conn.Close()
			f.endLeg(leg, "closed")
			return
		}
	}
	f.mu.Lock()
	ok := join.ok
	accept := join.accept
	tamper := join.tamper
	f.mu.Unlock()
	if !ok || accept == nil {
		close(join.stop)
		_ = leg.conn.Close()
		f.endLeg(leg, "closed")
		return
	}
	copyStreamFromChannel(accept.conn, join.dialData, tamper)
	close(join.stop)
	_ = accept.conn.Close()
	_ = leg.conn.Close()
	f.endLeg(leg, "joined")
}

// readDialLeg forwards what the dialer sends to the join and reports the
// dialer ending before the join was accepted.
func (f *FaultyRelay) readDialLeg(join *faultyJoin) {
	buffer := make([]byte, 32*1024)
	defer close(join.dialData)
	for {
		n, err := join.dial.conn.Read(buffer)
		if n > 0 {
			chunk := append([]byte(nil), buffer[:n]...)
			select {
			case join.dialData <- chunk:
			case <-join.stop:
				return
			case <-f.done:
				return
			}
		}
		if err != nil {
			select {
			case <-join.stop:
			default:
				close(join.dialClosed)
			}
			return
		}
	}
}

func (f *FaultyRelay) serveAccept(leg *faultyLeg, hello *relaypb.ClientHello) {
	var joinID [16]byte
	copy(joinID[:], hello.GetAccept().GetJoinId())

	f.mu.Lock()
	join := f.joins[joinID]
	if join != nil {
		delete(f.joins, joinID)
		join.ok = true
		join.tamper = f.tamper
	}
	f.mu.Unlock()

	if join == nil {
		f.refuseLeg(leg, faultyRefusal{reason: relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED})
		f.setAnswer(leg, relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED.String())
		_ = leg.conn.Close()
		f.endLeg(leg, "")
		return
	}

	if err := leg.writeMessage(joinedMessage()); err != nil {
		f.abortJoin(join)
		_ = leg.conn.Close()
		f.endLeg(leg, "closed")
		return
	}
	if err := join.dial.writeMessage(joinedMessage()); err != nil {
		f.abortJoin(join)
		_ = leg.conn.Close()
		_ = join.dial.conn.Close()
		f.endLeg(leg, "closed")
		return
	}
	runAcceptJoinedHook()

	f.mu.Lock()
	join.accept = leg
	f.mu.Unlock()
	f.setAnswer(leg, "joined")
	f.setAnswer(join.dial, "joined")
	close(join.done)

	copyStream(join.dial.conn, leg.conn, -1)
	_ = join.dial.conn.Close()
	_ = leg.conn.Close()
	f.endLeg(leg, "joined")
}

func (f *FaultyRelay) abortJoin(join *faultyJoin) {
	f.mu.Lock()
	join.ok = false
	f.mu.Unlock()
	close(join.done)
}

// JoinTo offers dials naming dialID to targetID's registration. An empty
// targetID removes the rule.
func (f *FaultyRelay) JoinTo(dialID, targetID string) {
	f.mu.Lock()
	if targetID == "" {
		delete(f.joinTo, dialID)
	} else {
		f.joinTo[dialID] = targetID
	}
	f.mu.Unlock()
}

// Tamper flips every bit of the byte at offset in the dialer-to-target
// direction of relayed connections joined later. A negative offset turns
// tampering off.
func (f *FaultyRelay) Tamper(offset int64) {
	f.mu.Lock()
	if offset < 0 {
		f.tamper = -1
	} else {
		f.tamper = offset
	}
	f.mu.Unlock()
}

// Refuse answers every later leg of kind with reason and closes it. kind must be
// register, dial or accept; any other kind is an error. The unspecified reason
// removes the rule.
func (f *FaultyRelay) Refuse(kind string, reason relaypb.RefuseReason, retryAfter time.Duration) error {
	switch kind {
	case "register", "dial", "accept":
	default:
		return fmt.Errorf("node: faulty relay: unknown refusal kind %q", kind)
	}
	f.mu.Lock()
	if reason == relaypb.RefuseReason_REFUSE_REASON_UNSPECIFIED {
		delete(f.refusals, kind)
	} else {
		f.refusals[kind] = faultyRefusal{reason: reason, retryAfter: retryAfter}
	}
	f.mu.Unlock()
	return nil
}

// CloseAtAccept closes every TCP connection accepted afterwards at once,
// before TLS.
func (f *FaultyRelay) CloseAtAccept(on bool) {
	f.mu.Lock()
	f.closeAtAccept = on
	f.mu.Unlock()
}

// Supersede sends Superseded on id's current registration leg and closes it.
// It reports false when the id has no registration.
func (f *FaultyRelay) Supersede(id string) bool {
	f.mu.Lock()
	leg := f.registrations[id]
	if leg != nil {
		delete(f.registrations, id)
	}
	f.mu.Unlock()
	if leg == nil {
		return false
	}
	_ = leg.writeMessage(supersededMessage())
	_ = leg.conn.Close()
	return true
}

// Registered reports whether id has a current registration.
func (f *FaultyRelay) Registered(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.registrations[id] != nil
}

// Control applies one control and returns the answer of supersede and
// registered; every other control answers false.
func (f *FaultyRelay) Control(req FaultyRelayControl) (bool, error) {
	switch req.Op {
	case "join_to":
		f.JoinTo(req.DialID, req.TargetID)
	case "tamper":
		f.Tamper(req.Offset)
	case "refuse":
		if err := f.Refuse(req.Kind, relaypb.RefuseReason(req.Reason), req.RetryAfter); err != nil {
			return false, err
		}
	case "close_at_accept":
		f.CloseAtAccept(req.On)
	case "supersede":
		return f.Supersede(req.ID), nil
	case "registered":
		return f.Registered(req.ID), nil
	default:
		return false, fmt.Errorf("node: faulty relay: unknown control %q", req.Op)
	}
	return false, nil
}

// Legs lists every accepted connection in arrival order.
func (f *FaultyRelay) Legs() []FaultyRelayLeg {
	f.mu.Lock()
	defer f.mu.Unlock()
	legs := make([]FaultyRelayLeg, 0, len(f.legs))
	for _, leg := range f.legs {
		legs = append(legs, FaultyRelayLeg{
			At:           leg.at,
			Remote:       leg.remote,
			Kind:         leg.kind,
			APIKey:       leg.apiKey,
			RendezvousID: leg.rendezvousID,
			Answer:       leg.answer,
		})
	}
	return legs
}

// Close stops the listener and closes every leg and relayed connection. It is
// idempotent.
func (f *FaultyRelay) Close() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	close(f.done)
	legs := append([]*faultyLeg(nil), f.legs...)
	f.mu.Unlock()

	_ = f.listener.Close()
	for _, leg := range legs {
		_ = leg.conn.Close()
	}
	f.wg.Wait()

	if f.logFile != nil {
		_ = f.logFile.Close()
	}
	return nil
}

func (f *FaultyRelay) forgetRegistration(id string, leg *faultyLeg) {
	f.mu.Lock()
	if f.registrations[id] == leg {
		delete(f.registrations, id)
	}
	f.mu.Unlock()
}

func (f *FaultyRelay) setAnswer(leg *faultyLeg, answer string) {
	f.mu.Lock()
	leg.answer = answer
	f.mu.Unlock()
}

func (f *FaultyRelay) refuseLeg(leg *faultyLeg, refusal faultyRefusal) {
	_ = leg.writeMessage(&relaypb.ServerMessage{
		Message: &relaypb.ServerMessage_Refused{
			Refused: &relaypb.Refused{
				Reason:       refusal.reason,
				RetryAfterMs: uint32(refusal.retryAfter / time.Millisecond),
			},
		},
	})
}

func (f *FaultyRelay) endLeg(leg *faultyLeg, fallback string) {
	f.mu.Lock()
	if leg.answer == "" {
		leg.answer = fallback
	}
	record := FaultyRelayLeg{
		At:           leg.at,
		Remote:       leg.remote,
		Kind:         leg.kind,
		APIKey:       leg.apiKey,
		RendezvousID: leg.rendezvousID,
		Answer:       leg.answer,
	}
	f.mu.Unlock()

	leg.logOnce.Do(func() { f.logLeg(record) })
}

func (f *FaultyRelay) logLeg(record FaultyRelayLeg) {
	if f.logFile == nil {
		return
	}
	f.logMu.Lock()
	defer f.logMu.Unlock()
	_, _ = fmt.Fprintf(f.logFile, "time=%s remote=%s kind=%s api_key=%s rendezvous_id=%s answer=%s\n",
		record.At.UTC().Format(time.RFC3339Nano), record.Remote, record.Kind, record.APIKey, record.RendezvousID, record.Answer)
}

func (l *faultyLeg) writeMessage(message *relaypb.ServerMessage) error {
	l.writeMu.Lock()
	defer l.writeMu.Unlock()
	return relaypb.WriteFrame(l.conn, message)
}

// copyStream copies src to dst until either side fails. When tamper is not
// negative, it flips every bit of the byte at that offset counted from the
// first byte copied.
func copyStream(dst, src net.Conn, tamper int64) {
	buffer := make([]byte, 32*1024)
	var offset int64
	for {
		n, err := src.Read(buffer)
		if n > 0 {
			if tamper >= 0 && offset <= tamper && tamper < offset+int64(n) {
				buffer[tamper-offset] ^= 0xff
			}
			offset += int64(n)
			if _, werr := dst.Write(buffer[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// copyStreamFromChannel copies what the dial-leg reader queued to dst until the
// channel closes. When tamper is not negative, it flips every bit of the byte
// at that offset counted from the first byte copied.
func copyStreamFromChannel(dst net.Conn, data <-chan []byte, tamper int64) {
	var offset int64
	for chunk := range data {
		if tamper >= 0 && offset <= tamper && tamper < offset+int64(len(chunk)) {
			chunk[tamper-offset] ^= 0xff
		}
		offset += int64(len(chunk))
		if _, err := dst.Write(chunk); err != nil {
			return
		}
	}
}

func helloKind(hello *relaypb.ClientHello) (kind, apiKey, rendezvousID string) {
	apiKey = hello.GetApiKey()
	switch request := hello.GetRequest().(type) {
	case *relaypb.ClientHello_Register:
		return "register", apiKey, request.Register.GetRendezvousId()
	case *relaypb.ClientHello_Dial:
		return "dial", apiKey, request.Dial.GetRendezvousId()
	case *relaypb.ClientHello_Accept:
		return "accept", apiKey, ""
	default:
		return "none", apiKey, ""
	}
}

func randomJoinID() ([16]byte, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return id, err
	}
	return id, nil
}

func registeredMessage() *relaypb.ServerMessage {
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Registered{Registered: &relaypb.Registered{}}}
}

func joinedMessage() *relaypb.ServerMessage {
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Joined{Joined: &relaypb.Joined{}}}
}

func supersededMessage() *relaypb.ServerMessage {
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Superseded{Superseded: &relaypb.Superseded{}}}
}

func pongMessage() *relaypb.ServerMessage {
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Pong{Pong: &relaypb.Pong{}}}
}

func joinOfferMessage(id [16]byte) *relaypb.ServerMessage {
	return &relaypb.ServerMessage{Message: &relaypb.ServerMessage_JoinOffer{JoinOffer: &relaypb.JoinOffer{JoinId: id[:]}}}
}
