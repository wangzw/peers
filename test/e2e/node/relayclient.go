package node

import (
	"errors"
	"time"
)

const (
	// relayClientDefaultBound bounds one open when the caller states none.
	relayClientDefaultBound = 15 * time.Second
	// relayClientWriteBound bounds one write to a relay.
	relayClientWriteBound = 5 * time.Second
	// relayClientChunk is the buffer a pump and a raw read use.
	relayClientChunk = 32 << 10
)

var errRelayClientUnimplemented = errors.New("node: relay client: relay protocol version 2 is not implemented")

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
}

// RelayClientOpenSpec describes one leg the scripted relay client opens.
type RelayClientOpenSpec struct {
	// Identity names the Ed25519 identity a Register uses; it is ignored for
	// every other kind.
	Identity string
	// Addr is the relay's canonical address.
	Addr string
	// Kind is "register", "dial", "accept", "request" or "none".
	Kind string
	// APIKey is the relay API key presented by the leg's requests; empty
	// presents none.
	APIKey string
	// ClaimedID is the rendezvous id a Register claims instead of the one
	// derived from the identity; empty derives it.
	ClaimedID string
	// DialID is the rendezvous id a Dial names.
	DialID string
	// AcceptID is the dial id an Accept answers.
	AcceptID string
	// AutoAccept answers every dial event on a registration leg with an accept
	// leg.
	AutoAccept bool
	// Keepalive sends a keepalive at that interval while the leg is registered;
	// zero sends none.
	Keepalive time.Duration
	// Bound bounds the whole open; zero uses 15 seconds.
	Bound time.Duration
	// Request is the request a leg of kind "request" sends.
	Request *RelayClientRequest
}

// RelayClientAnswer is the first protocol answer read on a leg.
type RelayClientAnswer struct {
	// Kind is "registered", "joined", "answered", "refused", "closed" or
	// "none".
	Kind string
	// Reason is the error code of a "refused" answer.
	Reason string
	// RetryAfter is the refusal's retry_after_ms.
	RetryAfter time.Duration
	// At is when the answer arrived or, for "none", when the bound expired.
	At time.Time
	// Status is the HTTP status of the answer read.
	Status int
	// Limit, Cause and CanonicalAddress are the refusal's fields.
	Limit, Cause, CanonicalAddress string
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
	// Code is the code a "key_invalid" carries.
	Code string
	// Reason is the reason a "dial_cancelled" or "closing" carries.
	Reason string
	// Limit is the limit a "dial_refused" carries.
	Limit string
	// AcceptLeg is the leg opened to answer a "dial" under AutoAccept; empty
	// when the answer failed.
	AcceptLeg string
	// AcceptAt is when that accept leg joined.
	AcceptAt time.Time
	// AcceptErr is why no accept leg was opened or joined.
	AcceptErr string
}

// RelayClientEventsResult reports a leg's events and its closure.
type RelayClientEventsResult struct {
	// Events are the events received after the first answer, in order.
	Events []RelayClientEvent
	// Closed reports whether the leg has closed.
	Closed bool
	// ClosedAt is when the leg closed; zero while it is open.
	ClosedAt time.Time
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
}

type relayClientIdentity struct {
	fingerprint string
}

type relayClientLeg struct{}

func (l *relayClientLeg) finish() {}

// RelayClientIdentity creates or returns a named Ed25519 identity on the node
// and returns the hexadecimal fingerprint of its public key.
func (a *Agent) RelayClientIdentity(name string) (string, error) {
	return "", errRelayClientUnimplemented
}

// RelayClientOpen opens one leg to a relay and reports its first answer.
func (a *Agent) RelayClientOpen(spec RelayClientOpenSpec) (RelayClientOpenResult, error) {
	return RelayClientOpenResult{}, errRelayClientUnimplemented
}

// RelayClientEvents returns the events a leg received after its first answer
// and reports whether it has closed.
func (a *Agent) RelayClientEvents(leg string) (RelayClientEventsResult, error) {
	return RelayClientEventsResult{}, errRelayClientUnimplemented
}

// RelayClientPump writes bytes at full speed on a joined leg for duration. A
// non-positive duration writes nothing.
func (a *Agent) RelayClientPump(leg string, duration time.Duration) error {
	return errRelayClientUnimplemented
}

// RelayClientStats reports the bytes a leg wrote and read with their first and
// last times.
func (a *Agent) RelayClientStats(leg string) (RelayClientStats, error) {
	return RelayClientStats{}, errRelayClientUnimplemented
}

// RelayClientClose sends close 1000 on a data connection and closes any other
// connection. It is idempotent, and the leg stays readable until the agent
// stops.
func (a *Agent) RelayClientClose(leg string) error {
	return errRelayClientUnimplemented
}
