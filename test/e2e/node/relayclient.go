package node

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

const (
	// relayClientDefaultBound bounds one open when the caller states none.
	relayClientDefaultBound = 15 * time.Second
	// relayClientWriteBound bounds one write to a relay.
	relayClientWriteBound = 5 * time.Second
	// relayClientChunk is the buffer a pump and a raw read use.
	relayClientChunk = 32 << 10
)

// RelayClientRequest describes the one HTTP request a leg of kind "request"
// sends.
type RelayClientRequest struct {
	// Method is the request method.
	Method string
	// Path is the request target.
	Path string
	// Header carries the request headers.
	Header map[string]string
	// Body is the request body.
	Body []byte
	// Raw, when set, is written as is instead of a request, for what no HTTP
	// client would send.
	Raw []byte
	// KeepOpen keeps the connection open after the answer instead of closing
	// it; RelayClientClose closes it.
	KeepOpen bool
}

// RelayClientOpenSpec describes one leg the scripted relay client opens.
type RelayClientOpenSpec struct {
	// Identity names the Ed25519 identity a Register uses; it is ignored for
	// every other kind.
	Identity string
	// Addr is the relay's canonical address.
	Addr string
	// Kind is "register", "dial", "accept", "decline", "connect", "nonce",
	// "replay", "request" or "none".
	Kind string
	// APIKey is the relay API key presented by the leg's requests; empty
	// presents none.
	APIKey string
	// ALPN lists the protocols the leg offers in TLS; empty offers http/1.1.
	ALPN []string
	// ClaimedID is the rendezvous id a Register claims instead of the one
	// derived from the identity; empty derives it.
	ClaimedID string
	// DialID is the rendezvous id a Dial names.
	DialID string
	// Purpose is the connection type a Dial declares; empty declares "link".
	Purpose string
	// NoPurpose leaves purpose out of a Dial's request, which the relay refuses
	// as invalid.
	NoPurpose bool
	// AcceptID is the dial id an Accept or Decline answers.
	AcceptID string
	// DeclineReason is the reason a Decline states; empty states busy.
	DeclineReason string
	// NoData stops a Dial after its token answer without opening the data
	// connection; the answer kind is "dialed".
	NoData bool
	// PublicKey is the public key a Register presents instead of the
	// identity's, as raw bytes; empty presents the identity's. The leg signs
	// with the identity it names.
	PublicKey []byte
	// Nonce is the nonce a Register presents instead of one it obtains, as
	// base64url; empty obtains one.
	Nonce string
	// RecordRegistration asks a Register to record the registration request
	// it sends.
	RecordRegistration bool
	// Replay is a registration request body a Replay leg posts as given.
	Replay []byte
	// EndpointURL is the data-plane endpoint a Connect leg opens.
	EndpointURL string
	// Token is the relay token a Connect leg presents; empty presents none.
	Token string
	// AutoAccept answers every dial event on a registration leg with an accept
	// leg.
	AutoAccept bool
	// Keepalive sends a keepalive at that interval while the leg is registered;
	// zero sends none.
	Keepalive time.Duration
	// Bound bounds the whole open; zero uses 15 seconds.
	Bound time.Duration
	// DataSendBuffer, when positive, sets the send buffer of the leg's data
	// connection before its TLS handshake, so a peer that stops reading holds
	// the leg's writes back after only a few kilobytes.
	DataSendBuffer int
	// Request is the request a leg of kind "request" sends.
	Request *RelayClientRequest
}

// RelayClientAnswer is the first protocol answer read on a leg.
type RelayClientAnswer struct {
	// Kind is "registered", "joined", "dialed", "answered", "refused",
	// "closed" or "none".
	Kind string
	// Reason is the error code of a "refused" answer.
	Reason string
	// RetryAfter is the refusal's retry_after_ms.
	RetryAfter time.Duration
	// At is when the answer arrived or, for "none", when the bound expired.
	At time.Time
	// Status is the HTTP status of the answer read.
	Status int
	// Close reports whether the answer states that the connection closes
	// after it.
	Close bool
	// Limit, Cause, CanonicalAddress and Detail are the refusal's fields.
	Limit, Cause, CanonicalAddress, Detail string
	// Supported is the refusal's supported protocol versions.
	Supported []int
	// Header is the answer's headers.
	Header map[string][]string
	// Body is the answer's body, up to 64 KiB.
	Body []byte
	// Token is the relay token a Dial or Accept answer granted.
	Token string
	// Endpoints are the data-plane endpoints a Dial or Accept answer offered.
	Endpoints []relayproto.Endpoint
	// DialID is the dial id a Dial answer stated.
	DialID string
	// Nonce is the nonce a Nonce leg obtained.
	Nonce string
}

// RelayClientOpenResult reports one opened leg.
type RelayClientOpenResult struct {
	// Leg is the leg identifier.
	Leg string
	// Answer is the first protocol answer.
	Answer RelayClientAnswer
}

// RelayClientEvent is one event a registered leg received after the first
// answer.
type RelayClientEvent struct {
	// Kind is the event name: "heartbeat", "dial", "dial_cancelled",
	// "dial_refused", "superseded", "key_invalid" or "closing".
	Kind string
	// At is when the event arrived.
	At time.Time
	// DialID and DialerTag are the ids a "dial" carries.
	DialID, DialerTag string
	// Purpose is the connection type a "dial" declares.
	Purpose string
	// Code is the code a "key_invalid" carries.
	Code string
	// Reason is the reason a "dial_cancelled" or "closing" carries.
	Reason string
	// Limit is the limit a "dial_refused" carries.
	Limit string
	// AcceptLeg is the leg opened to answer a "dial" under AutoAccept; empty
	// when the answer failed. An auto-accepted dial event is reported only
	// once its accept leg holds or has failed, never while it is still being
	// opened.
	AcceptLeg string
	// AcceptAt is when that accept leg joined.
	AcceptAt time.Time
	// AcceptErr is why no accept leg was opened or joined.
	AcceptErr string

	// pending holds an auto-accepted dial event out of eventsResult until
	// autoAccept records its outcome.
	pending bool
}

// RelayClientEventsResult reports a leg's events and its closure.
type RelayClientEventsResult struct {
	// Events are the events received after the first answer, in order.
	Events []RelayClientEvent
	// Closed reports whether the leg has closed.
	Closed bool
	// ClosedAt is when the leg closed; zero while it is open.
	ClosedAt time.Time
	// CloseCode and CloseReason are the close a data connection received; zero
	// and empty while it has received none.
	CloseCode   uint16
	CloseReason string
}

// RelayClientSecrets reports every relay token and nonce a leg received.
type RelayClientSecrets struct {
	// Tokens are the relay tokens, in the order they were granted.
	Tokens []string
	// Nonces are the nonces, in the order they were obtained.
	Nonces []string
}

// RelayClientStats reports the bytes a leg wrote and read with the first and
// last time of each direction.
type RelayClientStats struct {
	// BytesWritten is the number of payload bytes written on the leg.
	BytesWritten int64
	// BytesRead is the number of payload bytes read on the leg.
	BytesRead int64
	// FirstWrite and LastWrite bound the writes; zero when none happened.
	FirstWrite, LastWrite time.Time
	// FirstRead and LastRead bound the reads; zero when none happened.
	FirstRead, LastRead time.Time
	// Keepalives is the number of keepalives the relay answered.
	Keepalives int
	// KeepalivesStarted is the number of keepalives the leg started.
	KeepalivesStarted int
	// LastKeepaliveStatus is the status of the latest keepalive answer; zero
	// while none was answered.
	LastKeepaliveStatus int
}

type relayClientIdentity struct {
	pub         ed25519.PublicKey
	priv        ed25519.PrivateKey
	fingerprint string
}

type relayClientLeg struct {
	agent         *Agent
	id            string
	spec          RelayClientOpenSpec
	identity      *relayClientIdentity
	canonicalAddr string
	rendezvousID  string
	deadline      time.Time

	closeOne sync.Once
	done     chan struct{}
	first    chan RelayClientAnswer

	// writeMu serializes data writes and the close frame, so a write left
	// running in the background when a pump returns finishes before the leg's
	// next writer starts.
	writeMu sync.Mutex

	mu             sync.Mutex
	conn           net.Conn
	ws             *relayws.Conn
	answered       bool
	registrationID string
	events         []*RelayClientEvent
	closedAt       time.Time
	bytesWritten   int64
	bytesRead      int64
	firstWrite     time.Time
	lastWrite      time.Time
	firstRead      time.Time
	lastRead       time.Time
	tokens         []string
	nonces         []string
	registration   []byte
	pongs          int
	closeCode      uint16
	closeReason    string
	keepaliveStop  chan struct{}

	keepalives          int
	keepalivesStarted   int
	lastKeepaliveStatus int

	// pongPaused suppresses the automatic Pong while a hand-written
	// fragmented message is written, so the two writers never interleave.
	pongPaused atomic.Bool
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
	fp := relayproto.Fingerprint(pub)
	identity := &relayClientIdentity{pub: pub, priv: priv, fingerprint: hex.EncodeToString(fp[:])}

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
	case "none", "register", "dial", "accept", "decline", "connect", "nonce", "replay", "request":
	default:
		a.tb.Fatalf("node: unknown relay client leg kind %q", spec.Kind)
	}
	if spec.Kind == "request" && spec.Request == nil {
		a.tb.Fatalf("node: a request leg needs a request")
	}
	switch spec.Kind {
	case "accept", "decline":
		if spec.AcceptID == "" {
			a.tb.Fatalf("node: a %s leg needs the dial id it answers", spec.Kind)
		}
	case "connect":
		if endpoint, err := url.Parse(spec.EndpointURL); err != nil || endpoint.Host == "" {
			a.tb.Fatalf("node: connect leg endpoint %q is not a URL with a host", spec.EndpointURL)
		}
	case "replay":
		if len(spec.Replay) == 0 {
			a.tb.Fatalf("node: a replay leg needs a registration request")
		}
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
			id, err := relayaddr.ID(canonical, relayproto.Fingerprint(identity.pub))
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

	leg := &relayClientLeg{
		agent:         a,
		spec:          spec,
		identity:      identity,
		canonicalAddr: canonical,
		rendezvousID:  rendezvousID,
		deadline:      deadline,
		done:          make(chan struct{}),
		first:         make(chan RelayClientAnswer, 1),
	}
	if !a.addRelayClientLeg(leg) {
		a.tb.Fatalf("node: the relay client is closed")
	}
	go leg.serve()

	result := RelayClientOpenResult{Leg: leg.id}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		result.Answer = RelayClientAnswer{Kind: "none", At: time.Now()}
		leg.finish()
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
			leg.finish()
		}
	}
	return result
}

// RelayClientEvents returns the events a leg received after its first answer
// and reports whether it has closed.
func (a *Agent) RelayClientEvents(leg string) (RelayClientEventsResult, error) {
	var result RelayClientEventsResult
	err := Guard(func() { result = a.relayClientLeg(leg).eventsResult() })
	if err != nil {
		return RelayClientEventsResult{}, err
	}
	return result, nil
}

// relayClientPumpMargin bounds how long a pump waits past its duration for a
// write to finish. A write still held back after the margin completes in the
// leg's background, and the leg's next pump or close waits for it.
const relayClientPumpMargin = 500 * time.Millisecond

// RelayClientPump writes bytes at full speed on a joined leg for duration. A
// non-positive duration writes nothing. A write held back when the duration
// ends finishes in the leg's background, so the pump returns within the
// duration plus a short margin; the bytes of a write that had not finished by
// then are not counted until it does.
func (a *Agent) RelayClientPump(leg string, duration time.Duration) error {
	return Guard(func() { a.relayClientPump(leg, duration) })
}

// RelayClientPumpObserved is RelayClientPump, and it also reports whether a
// write was still in flight when the pump returned.
func (a *Agent) RelayClientPumpObserved(leg string, duration time.Duration) (bool, error) {
	var held bool
	err := Guard(func() { held = a.relayClientPump(leg, duration) })
	return held, err
}

func (a *Agent) relayClientPump(id string, duration time.Duration) bool {
	target := a.relayClientLeg(id)
	ws := target.dataConn()
	if ws == nil {
		a.tb.Fatalf("node: relay client leg %q has no joined data connection", id)
	}
	if duration <= 0 {
		return false
	}
	buffer := make([]byte, relayClientChunk)
	deadline := time.Now().Add(duration)
	done := make(chan struct{})
	go func() {
		defer close(done)
		target.writeMu.Lock()
		defer target.writeMu.Unlock()
		for time.Now().Before(deadline) {
			if err := ws.WriteBinary(buffer); err != nil {
				return
			}
			target.recordWrite(len(buffer))
		}
	}()
	timer := time.NewTimer(duration + relayClientPumpMargin)
	defer timer.Stop()
	select {
	case <-done:
		return false
	case <-timer.C:
		return true
	}
}

// RelayClientSetKeepalive starts, changes or stops the keepalives of a
// registered leg. A non-positive interval stops them.
func (a *Agent) RelayClientSetKeepalive(leg string, interval time.Duration) error {
	return Guard(func() { a.relayClientLeg(leg).setKeepalive(interval) })
}

// RelayClientSecrets reports every relay token and nonce a leg received.
func (a *Agent) RelayClientSecrets(leg string) (RelayClientSecrets, error) {
	var secrets RelayClientSecrets
	err := Guard(func() { secrets = a.relayClientLeg(leg).secrets() })
	if err != nil {
		return RelayClientSecrets{}, err
	}
	return secrets, nil
}

// RelayClientRegistration returns the registration request body a registering
// leg recorded.
func (a *Agent) RelayClientRegistration(leg string) ([]byte, error) {
	var data []byte
	err := Guard(func() {
		target := a.relayClientLeg(leg)
		target.mu.Lock()
		data = append([]byte(nil), target.registration...)
		target.mu.Unlock()
	})
	if err != nil {
		return nil, err
	}
	return data, nil
}

// RelayClientWrite sends one binary message on a joined leg. The payload may be
// empty.
func (a *Agent) RelayClientWrite(leg string, payload []byte) error {
	var werr error
	if err := Guard(func() { werr = a.relayClientWrite(leg, payload) }); err != nil {
		return err
	}
	return werr
}

func (a *Agent) relayClientWrite(id string, payload []byte) error {
	target := a.relayClientLeg(id)
	ws := target.dataConn()
	if ws == nil {
		return fmt.Errorf("node: relay client leg %s has no data connection", id)
	}
	if err := ws.WriteBinary(payload); err != nil {
		return fmt.Errorf("node: writing on relay client leg %s: %w", id, err)
	}
	target.recordWrite(len(payload))
	return nil
}

// RelayClientSend transfers exactly total bytes on a joined leg in binary
// messages of frameSize bytes each, the last one shorter; frameSize zero uses
// 32 KiB. It returns the bytes it wrote.
func (a *Agent) RelayClientSend(leg string, total int64, frameSize int) (int64, error) {
	var written int64
	err := Guard(func() { written = a.relayClientSend(leg, total, frameSize) })
	if err != nil {
		return 0, err
	}
	return written, nil
}

func (a *Agent) relayClientSend(id string, total int64, frameSize int) int64 {
	if total <= 0 {
		return 0
	}
	if frameSize <= 0 {
		frameSize = relayClientChunk
	}
	if frameSize > relayws.MaxMessage {
		frameSize = relayws.MaxMessage
	}
	target := a.relayClientLeg(id)
	ws := target.dataConn()
	if ws == nil {
		return 0
	}
	buffer := make([]byte, frameSize)
	var written int64
	for written < total {
		n := int64(frameSize)
		if rest := total - written; rest < n {
			n = rest
		}
		if err := ws.WriteBinary(buffer[:n]); err != nil {
			return written
		}
		target.recordWrite(int(n))
		written += n
	}
	return written
}

// RelayClientFlood sends binary messages of payloadSize bytes as fast as the
// leg allows for duration.
func (a *Agent) RelayClientFlood(leg string, payloadSize int, duration time.Duration) error {
	var werr error
	if err := Guard(func() { werr = a.relayClientFlood(leg, payloadSize, duration) }); err != nil {
		return err
	}
	return werr
}

func (a *Agent) relayClientFlood(id string, payloadSize int, duration time.Duration) error {
	if payloadSize < 0 {
		payloadSize = 0
	}
	if payloadSize > relayws.MaxMessage {
		payloadSize = relayws.MaxMessage
	}
	target := a.relayClientLeg(id)
	ws := target.dataConn()
	if ws == nil {
		return fmt.Errorf("node: relay client leg %s has no data connection", id)
	}
	if duration <= 0 {
		return nil
	}
	buffer := make([]byte, payloadSize)
	deadline := time.Now().Add(duration)
	var writeErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		target.writeMu.Lock()
		defer target.writeMu.Unlock()
		for time.Now().Before(deadline) {
			if err := ws.WriteBinary(buffer); err != nil {
				writeErr = err
				return
			}
			target.recordWrite(len(buffer))
		}
	}()
	timer := time.NewTimer(duration + relayClientPumpMargin)
	defer timer.Stop()
	endedByTimer := false
	select {
	case <-done:
	case <-timer.C:
		endedByTimer = true
		// Backpressure can hold the write in flight past the duration. End it with
		// a write deadline and wait for the writer to exit, so it releases the
		// leg's write lock before the caller reuses or closes the leg.
		_ = ws.SetWriteDeadline(time.Now())
		<-done
		_ = ws.SetWriteDeadline(time.Time{})
	}
	if !endedByTimer && writeErr != nil && !target.closed() {
		// The relay's backpressure can hold a write past the duration, and a peer
		// that closes the connection ends the flood. Any other write failure is
		// reported to the caller.
		return fmt.Errorf("node: flooding relay client leg %s: %w", id, writeErr)
	}
	return nil
}

// RelayClientPing sends count Pings on a joined leg, spaced by interval.
func (a *Agent) RelayClientPing(leg string, interval time.Duration, count int) error {
	var werr error
	if err := Guard(func() {
		target := a.relayClientLeg(leg)
		ws := target.dataConn()
		if ws == nil {
			werr = fmt.Errorf("node: relay client leg %s has no data connection", leg)
			return
		}
		for i := 0; i < count; i++ {
			if interval > 0 && i > 0 {
				time.Sleep(interval)
			}
			if err := ws.WritePing(nil); err != nil {
				// A relay that closes a leg for too many control frames ends the
				// pings; the leg's events report the close.
				select {
				case <-target.done:
				case <-time.After(100 * time.Millisecond):
				}
				if target.closed() {
					return
				}
				werr = fmt.Errorf("node: pinging relay client leg %s: %w", leg, err)
				return
			}
		}
	}); err != nil {
		return err
	}
	return werr
}

// RelayClientPongs reports how many Pongs a joined leg received.
func (a *Agent) RelayClientPongs(leg string) (int, error) {
	var pongs int
	err := Guard(func() {
		target := a.relayClientLeg(leg)
		target.mu.Lock()
		pongs = target.pongs
		target.mu.Unlock()
	})
	if err != nil {
		return 0, err
	}
	return pongs, nil
}

// RelayClientFragment sends one binary message in parts fragments on a joined
// leg: the first as a binary frame that is not final and each later one as a
// continuation, the last one final. Empty parts are allowed. No other write may
// run on the leg while it is called.
func (a *Agent) RelayClientFragment(leg string, parts [][]byte) error {
	var werr error
	if err := Guard(func() {
		target := a.relayClientLeg(leg)
		conn, ok := target.rawDataConn()
		if !ok {
			werr = fmt.Errorf("node: relay client leg %s has no data connection", leg)
			return
		}
		target.pongPaused.Store(true)
		defer target.pongPaused.Store(false)
		for i, part := range parts {
			opcode := byte(0x0)
			if i == 0 {
				opcode = 0x2
			}
			fin := i == len(parts)-1
			if err := writeMaskedClientFrame(conn, fin, opcode, part); err != nil {
				// The relay closes a data connection that starts a fragmented
				// message, which ends the operation; its events report the close.
				select {
				case <-target.done:
				case <-time.After(100 * time.Millisecond):
				}
				if target.closed() {
					return
				}
				werr = fmt.Errorf("node: fragmenting on relay client leg %s: %w", leg, err)
				return
			}
			target.recordWrite(len(part))
		}
	}); err != nil {
		return err
	}
	return werr
}

// RelayClientFragmentsEndless sends empty continuation frames that never end
// the message for duration, on a joined leg, until the relay closes the
// connection, which ends it without an error. Any other write failure is an
// error. No other write may run on the leg while it is called.
func (a *Agent) RelayClientFragmentsEndless(leg string, duration time.Duration) error {
	var werr error
	if err := Guard(func() {
		target := a.relayClientLeg(leg)
		conn, ok := target.rawDataConn()
		if !ok {
			werr = fmt.Errorf("node: relay client leg %s has no data connection", leg)
			return
		}
		if duration <= 0 {
			return
		}
		target.pongPaused.Store(true)
		defer target.pongPaused.Store(false)
		deadline := time.Now().Add(duration)
		for time.Now().Before(deadline) {
			if err := writeMaskedClientFrame(conn, false, 0x0, nil); err != nil {
				// The relay closing the connection is how this operation ends.
				select {
				case <-target.done:
				case <-time.After(100 * time.Millisecond):
				}
				if !target.closed() {
					werr = fmt.Errorf("node: sending endless fragments on relay client leg %s: %w", leg, err)
				}
				return
			}
			time.Sleep(time.Millisecond)
		}
	}); err != nil {
		return err
	}
	return werr
}

// writeMaskedClientFrame writes one masked client frame, which relayws cannot
// write: a fragmented message's parts and the continuations that never end it.
func writeMaskedClientFrame(conn net.Conn, fin bool, opcode byte, payload []byte) error {
	if len(payload) > relayws.MaxMessage {
		return relayws.ErrMessageTooBig
	}
	var header [14]byte
	opcodeByte := opcode
	if fin {
		opcodeByte |= 0x80
	}
	header[0] = opcodeByte
	n := 2
	switch {
	case len(payload) <= 125:
		header[1] = 0x80 | byte(len(payload))
	case len(payload) <= 0xffff:
		header[1] = 0x80 | 126
		binary.BigEndian.PutUint16(header[2:4], uint16(len(payload)))
		n = 4
	default:
		header[1] = 0x80 | 127
		binary.BigEndian.PutUint64(header[2:10], uint64(len(payload)))
		n = 10
	}
	var key [4]byte
	if _, err := rand.Read(key[:]); err != nil {
		return err
	}
	frame := make([]byte, n+4+len(payload))
	copy(frame, header[:n])
	copy(frame[n:], key[:])
	for i := range payload {
		frame[n+4+i] = payload[i] ^ key[i&3]
	}
	_, err := conn.Write(frame)
	return err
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

// RelayClientClose sends close 1000 on a data connection and closes any other
// connection. It is idempotent, and the leg stays readable until the agent
// stops.
func (a *Agent) RelayClientClose(leg string) error {
	return Guard(func() {
		target := a.relayClientLeg(leg)
		// Wait for a write left in the background by a pump before sending
		// the close frame.
		target.writeMu.Lock()
		if ws := target.dataConn(); ws != nil {
			_ = ws.WriteClose(uint16(relayproto.CloseNormal), "")
		}
		target.writeMu.Unlock()
		target.finish()
	})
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
	ctx, cancel := context.WithDeadline(context.Background(), l.deadline)
	defer cancel()
	switch l.spec.Kind {
	case "none":
		l.serveNone(ctx)
	case "register":
		l.serveRegister(ctx)
	case "dial", "accept":
		l.serveDial(ctx)
	case "decline":
		l.serveDecline(ctx)
	case "connect":
		l.serveConnect(ctx)
	case "nonce":
		l.serveNonce(ctx)
	case "replay":
		l.serveReplay(ctx)
	case "request":
		l.serveRequest(ctx)
	}
}

// relayClientDial opens a TLS connection to a relay, offering the ALPN
// protocols it is given (http/1.1 when it is given none) and trusting the
// certificate the relay presents.
func (a *Agent) relayClientDial(ctx context.Context, addr string, alpn []string) (*tls.Conn, error) {
	raw, err := a.dial(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	protocols := alpn
	if len(protocols) == 0 {
		protocols = []string{"http/1.1"}
	}
	conn := tls.Client(raw, &tls.Config{
		MinVersion:         tls.VersionTLS13,
		NextProtos:         protocols,
		InsecureSkipVerify: true,
	})
	if err := conn.HandshakeContext(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func (l *relayClientLeg) serveNone(ctx context.Context) {
	conn, err := l.agent.relayClientDial(ctx, l.spec.Addr, l.spec.ALPN)
	if err != nil {
		l.deliver(noneOrClosed(err))
		l.finish()
		return
	}
	l.setConn(conn)
	_ = conn.SetReadDeadline(l.deadline)
	buffer := make([]byte, 256)
	for {
		if _, err := conn.Read(buffer); err != nil {
			l.deliver(noneOrClosed(err))
			l.finish()
			return
		}
	}
}

// relayClientExchange is one request's connection and buffered reader.
type relayClientExchange struct {
	conn *tls.Conn
	br   *bufio.Reader
}

func (l *relayClientLeg) exchange(ctx context.Context, addr, method, path, apiKey string, header http.Header, body []byte) (*relayClientExchange, *http.Response, error) {
	conn, err := l.agent.relayClientDial(ctx, addr, l.spec.ALPN)
	if err != nil {
		return nil, nil, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	request := &http.Request{
		Method:        method,
		URL:           &url.URL{Scheme: "https", Host: addr, Path: path},
		Host:          addr,
		Header:        http.Header{},
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		ContentLength: int64(len(body)),
	}
	for name, values := range header {
		for _, value := range values {
			request.Header.Add(name, value)
		}
	}
	if apiKey != "" {
		request.Header.Set("Authorization", "Bearer "+apiKey)
	}
	if body != nil {
		request.Body = io.NopCloser(bytes.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
	}
	if err := request.Write(conn); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, request)
	if err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	return &relayClientExchange{conn: conn, br: br}, resp, nil
}

func (l *relayClientLeg) serveRegister(ctx context.Context) {
	nonceString := l.spec.Nonce
	var rawNonce []byte
	if nonceString != "" {
		rawNonce, _ = base64.RawURLEncoding.DecodeString(nonceString)
		if rawNonce == nil {
			rawNonce = []byte(nonceString)
		}
	} else {
		x, resp, err := l.exchange(ctx, l.spec.Addr, http.MethodPost, relayproto.PathNonces, l.spec.APIKey, nil, nil)
		if err != nil {
			l.deliver(noneOrClosed(err))
			l.finish()
			return
		}
		answer, body, rerr := relayClientAnswerFrom(resp)
		_ = x.conn.Close()
		if resp.StatusCode/100 != 2 {
			if rerr != nil {
				answer = relayClientAnsweredStatus(resp)
			}
			l.deliver(answer)
			l.finish()
			return
		}
		if rerr != nil {
			l.deliver(RelayClientAnswer{Kind: "closed", At: time.Now()})
			l.finish()
			return
		}
		nonce, err := relayproto.DecodeNonce(body)
		if err != nil {
			l.deliver(answer)
			l.finish()
			return
		}
		nonceString = nonce.Nonce
		rawNonce, err = base64.RawURLEncoding.DecodeString(nonceString)
		if err != nil {
			l.deliver(answer)
			l.finish()
			return
		}
		l.recordNonce(nonceString)
	}

	publicKey := l.identity.pub
	if len(l.spec.PublicKey) > 0 {
		publicKey = l.spec.PublicKey
	}
	statement := relayproto.RegistrationStatement(rawNonce, l.canonicalAddr, l.rendezvousID)
	registration := relayproto.RegistrationRequest{
		PublicKey:    base64.RawURLEncoding.EncodeToString(publicKey),
		Address:      l.canonicalAddr,
		RendezvousID: l.rendezvousID,
		Nonce:        nonceString,
		Signature:    base64.RawURLEncoding.EncodeToString(ed25519.Sign(l.identity.priv, statement)),
	}
	payload, err := json.Marshal(registration)
	if err != nil {
		l.deliver(RelayClientAnswer{Kind: "answered", At: time.Now()})
		l.finish()
		return
	}
	if l.spec.RecordRegistration {
		l.setRegistration(payload)
	}
	l.postRegistration(ctx, payload)
}

// postRegistration posts a registration request and reads its event stream.
func (l *relayClientLeg) postRegistration(ctx context.Context, payload []byte) {
	x, resp, err := l.exchange(ctx, l.spec.Addr, http.MethodPost, relayproto.PathRegistrations, l.spec.APIKey, nil, payload)
	if err != nil {
		l.deliver(noneOrClosed(err))
		l.finish()
		return
	}
	if resp.StatusCode/100 != 2 {
		l.finishWithAnswer(x, resp)
		return
	}
	l.setConn(x.conn)
	l.readRegistrationStream(x.conn, resp)
}

func (l *relayClientLeg) serveReplay(ctx context.Context) {
	if len(l.spec.Replay) == 0 {
		l.deliver(RelayClientAnswer{Kind: "answered", At: time.Now()})
		l.finish()
		return
	}
	l.postRegistration(ctx, l.spec.Replay)
}

func (l *relayClientLeg) serveNonce(ctx context.Context) {
	x, resp, err := l.exchange(ctx, l.spec.Addr, http.MethodPost, relayproto.PathNonces, l.spec.APIKey, nil, nil)
	if err != nil {
		l.deliver(noneOrClosed(err))
		l.finish()
		return
	}
	answer, body, rerr := relayClientAnswerFrom(resp)
	_ = x.conn.Close()
	if resp.StatusCode/100 == 2 {
		if rerr != nil {
			l.deliver(RelayClientAnswer{Kind: "closed", At: time.Now()})
			l.finish()
			return
		}
		if nonce, err := relayproto.DecodeNonce(body); err == nil {
			answer.Nonce = nonce.Nonce
			l.recordNonce(nonce.Nonce)
		}
	} else if rerr != nil {
		answer = relayClientAnsweredStatus(resp)
	}
	l.deliver(answer)
	l.finish()
}

func (l *relayClientLeg) serveDecline(ctx context.Context) {
	reason := relayproto.DeclineReason(l.spec.DeclineReason)
	if reason == "" {
		reason = relayproto.DeclineBusy
	}
	payload, err := json.Marshal(relayproto.DeclineRequest{Reason: reason})
	if err != nil {
		l.deliver(RelayClientAnswer{Kind: "answered", At: time.Now()})
		l.finish()
		return
	}
	x, resp, err := l.exchange(ctx, l.spec.Addr, http.MethodPost, relayproto.PathDials+"/"+l.spec.AcceptID+"/decline", l.spec.APIKey, nil, payload)
	if err != nil {
		l.deliver(noneOrClosed(err))
		l.finish()
		return
	}
	answer, _, rerr := relayClientAnswerFrom(resp)
	_ = x.conn.Close()
	if resp.StatusCode/100 == 2 {
		if rerr != nil {
			answer = RelayClientAnswer{Kind: "closed", At: time.Now()}
		}
	} else if rerr != nil {
		answer = relayClientAnsweredStatus(resp)
	}
	l.deliver(answer)
	l.finish()
}

func (l *relayClientLeg) serveConnect(ctx context.Context) {
	endpointURL, err := url.Parse(l.spec.EndpointURL)
	if err != nil || endpointURL.Host == "" {
		l.deliver(RelayClientAnswer{Kind: "answered", At: time.Now()})
		l.finish()
		return
	}
	dataConn, err := l.dialData(ctx, endpointURL)
	if err != nil {
		l.deliver(noneOrClosed(err))
		l.finish()
		return
	}
	header := http.Header{}
	if l.spec.Token != "" {
		header.Set("Authorization", "Bearer "+l.spec.Token)
	}
	ws, wsResp, werr := relayws.Client(ctx, dataConn, relayws.ClientRequest{
		URL:         endpointURL,
		Subprotocol: relayproto.Subprotocol,
		Header:      header,
	})
	if werr != nil {
		answer := RelayClientAnswer{Kind: "closed", At: time.Now()}
		if wsResp != nil {
			if refused, _, rerr := relayClientAnswerFrom(wsResp); rerr == nil && refused.Kind == "refused" {
				answer = refused
			}
		}
		_ = dataConn.Close()
		l.deliver(answer)
		l.finish()
		return
	}
	l.setDataConn(ws, dataConn)
	if l.spec.Token != "" {
		l.recordToken(l.spec.Token)
	}
	l.deliver(RelayClientAnswer{Kind: "joined", Status: http.StatusSwitchingProtocols, At: time.Now()})
	go l.readData()
}

func (l *relayClientLeg) readRegistrationStream(conn net.Conn, resp *http.Response) {
	br := bufio.NewReader(resp.Body)
	for {
		name, data, err := relayClientReadEvent(br)
		if err != nil {
			l.deliver(RelayClientAnswer{Kind: "closed", At: time.Now()})
			l.finish()
			return
		}
		event, err := relayproto.DecodeEvent(name, data)
		if errors.Is(err, relayproto.ErrUnknownEvent) {
			continue
		}
		if err != nil {
			l.recordEvent(&RelayClientEvent{Kind: "bad event", At: time.Now(), Reason: err.Error()})
			continue
		}
		switch ev := event.(type) {
		case relayproto.Registered:
			l.setRegistrationID(ev.RegistrationID)
			_ = conn.SetDeadline(time.Time{})
			l.deliver(RelayClientAnswer{Kind: "registered", Status: http.StatusOK, At: time.Now(), Header: resp.Header, Body: data})
			l.setKeepalive(l.spec.Keepalive)
		case relayproto.Heartbeat:
			l.recordEvent(&RelayClientEvent{Kind: ev.EventName(), At: time.Now()})
		case relayproto.Dial:
			dial := &RelayClientEvent{Kind: ev.EventName(), At: time.Now(), DialID: ev.DialID, DialerTag: ev.DialerTag, Purpose: string(ev.Purpose)}
			if l.spec.AutoAccept {
				dial.pending = true
				l.recordEvent(dial)
				go l.autoAccept(dial, ev.DialID)
			} else {
				l.recordEvent(dial)
			}
		case relayproto.DialCancelled:
			l.recordEvent(&RelayClientEvent{Kind: ev.EventName(), At: time.Now(), DialID: ev.DialID, Reason: ev.Reason})
		case relayproto.DialRefused:
			l.recordEvent(&RelayClientEvent{Kind: ev.EventName(), At: time.Now(), Limit: string(ev.Limit), DialerTag: ev.DialerTag})
		case relayproto.Superseded:
			l.recordEvent(&RelayClientEvent{Kind: ev.EventName(), At: time.Now()})
		case relayproto.KeyInvalid:
			l.recordEvent(&RelayClientEvent{Kind: ev.EventName(), At: time.Now(), Code: string(ev.Code)})
		case relayproto.Closing:
			l.recordEvent(&RelayClientEvent{Kind: ev.EventName(), At: time.Now(), Reason: ev.Reason})
		}
	}
}

// relayClientReadEvent reads one server-sent event and returns its name and
// data.
func relayClientReadEvent(br *bufio.Reader) (string, []byte, error) {
	var name string
	var data bytes.Buffer
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return "", nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if name != "" {
				return name, data.Bytes(), nil
			}
			continue
		}
		if value, ok := strings.CutPrefix(line, "event:"); ok {
			name = strings.TrimSpace(value)
		}
		if value, ok := strings.CutPrefix(line, "data:"); ok {
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			data.WriteString(strings.TrimSpace(value))
		}
	}
}

// setKeepalive starts, changes or stops the leg's keepalives.
func (l *relayClientLeg) setKeepalive(interval time.Duration) {
	l.mu.Lock()
	if l.keepaliveStop != nil {
		close(l.keepaliveStop)
		l.keepaliveStop = nil
	}
	if interval <= 0 {
		l.mu.Unlock()
		return
	}
	stop := make(chan struct{})
	l.keepaliveStop = stop
	l.mu.Unlock()
	go l.keepaliveLoop(interval, stop)
}

func (l *relayClientLeg) keepaliveLoop(interval time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-l.done:
			return
		case <-stop:
			return
		case <-ticker.C:
			// A tick and the stop can both be ready; take the start under the
			// lock that the stop holds when it closes, so no keepalive starts
			// once the stop has returned.
			l.mu.Lock()
			if l.keepaliveStop != stop {
				l.mu.Unlock()
				return
			}
			l.keepalivesStarted++
			l.mu.Unlock()
			id := l.registrationIDValue()
			if id == "" {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), relayClientWriteBound)
			x, resp, err := l.exchange(ctx, l.spec.Addr, http.MethodPost, relayproto.PathRegistrations+"/"+id+"/keepalive", l.spec.APIKey, nil, nil)
			cancel()
			if err != nil {
				continue
			}
			l.recordKeepalive(resp.StatusCode)
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
			_ = x.conn.Close()
		}
	}
}

func (l *relayClientLeg) autoAccept(event *RelayClientEvent, dialID string) {
	result, err := l.agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:     l.spec.Addr,
		Kind:     "accept",
		APIKey:   l.spec.APIKey,
		AcceptID: dialID,
		Bound:    l.spec.Bound,
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	event.pending = false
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

func (l *relayClientLeg) serveDial(ctx context.Context) {
	var (
		x         *relayClientExchange
		resp      *http.Response
		err       error
		answer    RelayClientAnswer
		token     string
		endpoints []relayproto.Endpoint
		dialID    string
	)
	if l.spec.Kind == "dial" {
		purpose := l.spec.Purpose
		if purpose == "" {
			purpose = string(relayproto.PurposeLink)
		}
		var payload []byte
		if l.spec.NoPurpose {
			payload, _ = json.Marshal(map[string]string{"rendezvous_id": l.spec.DialID})
		} else {
			payload, _ = json.Marshal(relayproto.DialRequest{RendezvousID: l.spec.DialID, Purpose: relayproto.Purpose(purpose)})
		}
		x, resp, err = l.exchange(ctx, l.spec.Addr, http.MethodPost, relayproto.PathDials, l.spec.APIKey, nil, payload)
		if err != nil {
			l.deliver(noneOrClosed(err))
			l.finish()
			return
		}
		answer, body, rerr := relayClientAnswerFrom(resp)
		_ = x.conn.Close()
		if resp.StatusCode/100 != 2 {
			if rerr != nil {
				answer = relayClientAnsweredStatus(resp)
			}
			l.deliver(answer)
			l.finish()
			return
		}
		if rerr != nil {
			l.deliver(RelayClientAnswer{Kind: "closed", At: time.Now()})
			l.finish()
			return
		}
		decoded, derr := relayproto.DecodeDialResponse(body)
		if derr != nil {
			l.deliver(answer)
			l.finish()
			return
		}
		token, endpoints, dialID = decoded.Token, decoded.Endpoints, decoded.DialID
	} else {
		x, resp, err = l.exchange(ctx, l.spec.Addr, http.MethodPost, relayproto.PathDials+"/"+l.spec.AcceptID+"/accept", l.spec.APIKey, nil, nil)
		if err != nil {
			l.deliver(noneOrClosed(err))
			l.finish()
			return
		}
		answer, body, rerr := relayClientAnswerFrom(resp)
		_ = x.conn.Close()
		if resp.StatusCode/100 != 2 {
			if rerr != nil {
				answer = relayClientAnsweredStatus(resp)
			}
			l.deliver(answer)
			l.finish()
			return
		}
		if rerr != nil {
			l.deliver(RelayClientAnswer{Kind: "closed", At: time.Now()})
			l.finish()
			return
		}
		decoded, derr := relayproto.DecodeAcceptResponse(body)
		if derr != nil {
			l.deliver(answer)
			l.finish()
			return
		}
		token, endpoints = decoded.Token, decoded.Endpoints
	}
	l.recordToken(token)
	answer.Kind = "answered"
	answer.Status = resp.StatusCode
	answer.At = time.Now()
	answer.Header = resp.Header
	answer.Token = token
	answer.Endpoints = endpoints
	answer.DialID = dialID
	if l.spec.Kind == "dial" && l.spec.NoData {
		answer.Kind = "dialed"
		l.deliver(answer)
		l.finish()
		return
	}

	var endpoint *relayproto.Endpoint
	for i := range endpoints {
		if endpoints[i].Protocol == relayproto.ProtocolWebSocket {
			endpoint = &endpoints[i]
			break
		}
	}
	if endpoint == nil {
		l.deliver(answer)
		l.finish()
		return
	}
	endpointURL, uerr := url.Parse(endpoint.URL)
	if uerr != nil || endpointURL.Host == "" || endpointURL.Scheme != "ws" && endpointURL.Scheme != "wss" {
		l.deliver(answer)
		l.finish()
		return
	}
	dataConn, derr := l.dialData(ctx, endpointURL)
	if derr != nil {
		l.deliver(noneOrClosed(derr))
		l.finish()
		return
	}
	ws, wsResp, werr := relayws.Client(ctx, dataConn, relayws.ClientRequest{
		URL:         endpointURL,
		Subprotocol: relayproto.Subprotocol,
		Header:      http.Header{"Authorization": {"Bearer " + token}},
	})
	if werr != nil {
		failed := RelayClientAnswer{Kind: "closed", At: time.Now()}
		if wsResp != nil {
			if refused, _, rerr := relayClientAnswerFrom(wsResp); rerr == nil && refused.Kind == "refused" {
				failed = refused
			}
		}
		_ = dataConn.Close()
		l.deliver(failed)
		l.finish()
		return
	}
	l.setDataConn(ws, dataConn)
	l.deliver(RelayClientAnswer{
		Kind:      "joined",
		Status:    http.StatusSwitchingProtocols,
		At:        time.Now(),
		Header:    resp.Header,
		Token:     token,
		Endpoints: endpoints,
		DialID:    dialID,
	})
	go l.readData()
}

func (l *relayClientLeg) dialData(ctx context.Context, endpoint *url.URL) (net.Conn, error) {
	raw, err := l.agent.dial(ctx, "tcp", endpoint.Host)
	if err != nil {
		return nil, err
	}
	if l.spec.DataSendBuffer > 0 {
		tc, ok := raw.(*net.TCPConn)
		if !ok {
			_ = raw.Close()
			return nil, fmt.Errorf("node: the data connection is a %T, not a TCP connection", raw)
		}
		if err := tc.SetWriteBuffer(l.spec.DataSendBuffer); err != nil {
			_ = raw.Close()
			return nil, err
		}
	}
	if endpoint.Scheme != "wss" {
		return raw, nil
	}
	conn := tls.Client(raw, &tls.Config{
		MinVersion:         tls.VersionTLS13,
		NextProtos:         []string{"http/1.1"},
		InsecureSkipVerify: true,
	})
	if err := conn.HandshakeContext(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func (l *relayClientLeg) readData() {
	ws := l.dataConn()
	if ws == nil {
		return
	}
	buffer := make([]byte, relayClientChunk)
	for {
		frame, err := ws.NextFrame(buffer)
		if err != nil {
			l.finish()
			return
		}
		switch frame.Kind {
		case relayws.FrameBinary:
			l.recordRead(frame.N)
		case relayws.FramePing:
			if !l.pongPaused.Load() {
				_ = ws.WritePong(buffer[:frame.N])
			}
		case relayws.FramePong:
			l.recordPong()
		case relayws.FrameClose:
			l.recordClose(frame.Code, frame.Reason)
			l.finish()
			return
		}
	}
}

func (l *relayClientLeg) serveRequest(ctx context.Context) {
	conn, err := l.agent.relayClientDial(ctx, l.spec.Addr, l.spec.ALPN)
	if err != nil {
		l.deliver(noneOrClosed(err))
		l.finish()
		return
	}
	l.setConn(conn)
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	request := l.spec.Request
	var parsed *http.Request
	if len(request.Raw) > 0 {
		if _, err := conn.Write(request.Raw); err != nil {
			l.deliver(noneOrClosed(err))
			l.finish()
			return
		}
	} else {
		path := request.Path
		if path == "" {
			path = "/"
		}
		parsed = &http.Request{
			Method:        request.Method,
			URL:           &url.URL{Scheme: "https", Host: l.spec.Addr, Path: path},
			Host:          l.spec.Addr,
			Header:        http.Header{},
			Proto:         "HTTP/1.1",
			ProtoMajor:    1,
			ProtoMinor:    1,
			ContentLength: int64(len(request.Body)),
		}
		for name, value := range request.Header {
			parsed.Header.Set(name, value)
		}
		if request.Body != nil {
			parsed.Body = io.NopCloser(bytes.NewReader(request.Body))
			parsed.Header.Set("Content-Type", "application/json")
		}
		if err := parsed.Write(conn); err != nil {
			l.deliver(noneOrClosed(err))
			l.finish()
			return
		}
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, parsed)
	if err != nil {
		l.deliver(noneOrClosed(err))
		l.finish()
		return
	}
	answer, _, rerr := relayClientAnswerFrom(resp)
	if rerr != nil {
		answer = relayClientAnsweredStatus(resp)
	}
	l.deliver(answer)
	if request.KeepOpen && rerr == nil {
		_ = conn.SetDeadline(time.Time{})
		l.setConn(conn)
		go l.readUntilClose(conn)
		return
	}
	_ = conn.Close()
	l.finish()
}

// readUntilClose finishes the leg when the connection closes.
func (l *relayClientLeg) readUntilClose(conn net.Conn) {
	buffer := make([]byte, relayClientChunk)
	for {
		if _, err := conn.Read(buffer); err != nil {
			l.finish()
			return
		}
	}
}

func (l *relayClientLeg) finishWithAnswer(x *relayClientExchange, resp *http.Response) {
	answer, _, rerr := relayClientAnswerFrom(resp)
	if rerr != nil {
		answer = relayClientAnsweredStatus(resp)
	}
	l.deliver(answer)
	_ = x.conn.Close()
	l.finish()
}

// relayClientAnswerBodyLimit caps the body a successful answer reports.
const relayClientAnswerBodyLimit = 64 << 10

// relayClientErrorBodyLimit caps the body read to decode a relay error, as the
// scripted client read it before it reported answer bodies.
const relayClientErrorBodyLimit = 4 << 10

// relayClientAnswerFrom reads an answer's status, headers and body and, when
// the body carries a relay error, its refusal fields. A successful answer's
// body is read up to relayClientAnswerBodyLimit; an error answer's up to
// relayClientErrorBodyLimit. It returns the body it read and the read's error,
// which a caller that requires the whole body reports as a closed connection.
func relayClientAnswerFrom(resp *http.Response) (RelayClientAnswer, []byte, error) {
	limit := int64(relayClientAnswerBodyLimit)
	if resp.StatusCode/100 != 2 {
		limit = relayClientErrorBodyLimit
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit))
	if err != nil {
		return RelayClientAnswer{}, nil, err
	}
	answer := RelayClientAnswer{
		Kind:   "answered",
		Status: resp.StatusCode,
		Close:  resp.Close,
		At:     time.Now(),
		Header: resp.Header,
		Body:   body,
	}
	if resp.StatusCode/100 == 2 {
		return answer, body, nil
	}
	decoded, derr := relayproto.DecodeErrorBody(body)
	if derr != nil {
		return answer, body, nil
	}
	answer.Kind = "refused"
	answer.Reason = string(decoded.Error.Code)
	answer.Limit = string(decoded.Error.Limit)
	answer.Cause = decoded.Error.Cause
	answer.CanonicalAddress = decoded.Error.CanonicalAddress
	answer.Detail = decoded.Error.Detail
	answer.Supported = append([]int(nil), decoded.Error.Supported...)
	if decoded.Error.RetryAfterMS != nil {
		answer.RetryAfter = time.Duration(*decoded.Error.RetryAfterMS) * time.Millisecond
	}
	return answer, body, nil
}

// relayClientAnsweredStatus is the answer reported when an error answer's body
// could not be read: its status, as the scripted client reported it before it
// read bodies.
func relayClientAnsweredStatus(resp *http.Response) RelayClientAnswer {
	return RelayClientAnswer{Kind: "answered", Status: resp.StatusCode, At: time.Now()}
}

// noneOrClosed maps a failed connection to the answer it leaves: the bound
// expiring is "none", and any other failure, the relay closing the connection
// among them, is "closed".
func noneOrClosed(err error) RelayClientAnswer {
	kind := "closed"
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout() {
		kind = "none"
	}
	return RelayClientAnswer{Kind: kind, At: time.Now()}
}

func (l *relayClientLeg) setConn(conn net.Conn) {
	l.mu.Lock()
	l.conn = conn
	closed := !l.closedAt.IsZero()
	l.mu.Unlock()
	if closed {
		_ = conn.Close()
	}
}

func (l *relayClientLeg) setDataConn(ws *relayws.Conn, conn net.Conn) {
	l.mu.Lock()
	l.ws = ws
	l.conn = conn
	closed := !l.closedAt.IsZero()
	l.mu.Unlock()
	if closed {
		_ = conn.Close()
	}
}

func (l *relayClientLeg) dataConn() *relayws.Conn {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ws
}

// rawDataConn returns the joined leg's underlying connection, for frames relayws
// cannot write.
func (l *relayClientLeg) rawDataConn() (net.Conn, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ws == nil || l.conn == nil {
		return nil, false
	}
	return l.conn, true
}

func (l *relayClientLeg) setRegistrationID(id string) {
	l.mu.Lock()
	l.registrationID = id
	l.mu.Unlock()
}

func (l *relayClientLeg) registrationIDValue() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.registrationID
}

func (l *relayClientLeg) recordEvent(event *RelayClientEvent) {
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

// closed reports whether the leg has finished.
func (l *relayClientLeg) closed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.closedAt.IsZero()
}

func (l *relayClientLeg) finish() {
	l.mu.Lock()
	if l.closedAt.IsZero() {
		l.closedAt = time.Now()
	}
	conn := l.conn
	if l.keepaliveStop != nil {
		close(l.keepaliveStop)
		l.keepaliveStop = nil
	}
	l.mu.Unlock()
	l.closeOne.Do(func() {
		close(l.done)
		if conn != nil {
			_ = conn.Close()
		}
	})
}

func (l *relayClientLeg) recordToken(token string) {
	if token == "" {
		return
	}
	l.mu.Lock()
	l.tokens = append(l.tokens, token)
	l.mu.Unlock()
}

func (l *relayClientLeg) recordNonce(nonce string) {
	if nonce == "" {
		return
	}
	l.mu.Lock()
	l.nonces = append(l.nonces, nonce)
	l.mu.Unlock()
}

func (l *relayClientLeg) setRegistration(data []byte) {
	l.mu.Lock()
	l.registration = data
	l.mu.Unlock()
}

func (l *relayClientLeg) recordPong() {
	l.mu.Lock()
	l.pongs++
	l.mu.Unlock()
}

func (l *relayClientLeg) recordKeepalive(status int) {
	l.mu.Lock()
	l.keepalives++
	l.lastKeepaliveStatus = status
	l.mu.Unlock()
}

func (l *relayClientLeg) recordClose(code uint16, reason string) {
	l.mu.Lock()
	l.closeCode = code
	l.closeReason = reason
	l.mu.Unlock()
}

func (l *relayClientLeg) secrets() RelayClientSecrets {
	l.mu.Lock()
	defer l.mu.Unlock()
	return RelayClientSecrets{
		Tokens: append([]string(nil), l.tokens...),
		Nonces: append([]string(nil), l.nonces...),
	}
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
		BytesWritten:        l.bytesWritten,
		BytesRead:           l.bytesRead,
		FirstWrite:          l.firstWrite,
		LastWrite:           l.lastWrite,
		FirstRead:           l.firstRead,
		LastRead:            l.lastRead,
		Keepalives:          l.keepalives,
		KeepalivesStarted:   l.keepalivesStarted,
		LastKeepaliveStatus: l.lastKeepaliveStatus,
	}
}

func (l *relayClientLeg) eventsResult() RelayClientEventsResult {
	l.mu.Lock()
	defer l.mu.Unlock()
	events := make([]RelayClientEvent, 0, len(l.events))
	for _, event := range l.events {
		if event.pending {
			continue
		}
		events = append(events, RelayClientEvent{
			Kind:      event.Kind,
			At:        event.At,
			DialID:    event.DialID,
			DialerTag: event.DialerTag,
			Purpose:   event.Purpose,
			Code:      event.Code,
			Reason:    event.Reason,
			Limit:     event.Limit,
			AcceptLeg: event.AcceptLeg,
			AcceptAt:  event.AcceptAt,
			AcceptErr: event.AcceptErr,
		})
	}
	return RelayClientEventsResult{
		Events:      events,
		Closed:      !l.closedAt.IsZero(),
		ClosedAt:    l.closedAt,
		CloseCode:   l.closeCode,
		CloseReason: l.closeReason,
	}
}
