package harness

import (
	"testing"
	"time"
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
}

// RelayClientLegSpec describes one leg for the scripted relay client on a node
// to open.
type RelayClientLegSpec struct {
	// Identity names the identity a Register uses; it is ignored for every
	// other kind.
	Identity string
	// Addr is the relay's host:port.
	Addr string
	// Fingerprint is the relay protocol version 1 certificate pin. Version 2
	// pins no certificate, so setting it fails the test.
	Fingerprint string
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

// RelayClientLeg reports one opened leg.
type RelayClientLeg struct {
	// Leg is the leg identifier.
	Leg string
	// Answer is the first protocol answer.
	Answer RelayClientAnswer
}

// RelayClientEvent is one event a registered leg received after its first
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

// RelayClientEvents reports a leg's events and its closure.
type RelayClientEvents struct {
	// Events are the messages received after the first answer.
	Events []RelayClientEvent
	// Closed reports whether the leg has closed.
	Closed bool
	// ClosedAt is when the leg closed.
	ClosedAt time.Time
}

// RelayClientPumpSpec describes one pump of a joined leg.
type RelayClientPumpSpec struct {
	// Duration is how long to write at full speed; zero or less stays silent.
	Duration time.Duration
}

// RelayClientStats reports the bytes a leg wrote and read.
type RelayClientStats struct {
	// BytesWritten is the number of bytes written.
	BytesWritten int64
	// BytesRead is the number of bytes read.
	BytesRead int64
	// FirstWrite and LastWrite bound the writes.
	FirstWrite, LastWrite time.Time
	// FirstRead and LastRead bound the reads.
	FirstRead, LastRead time.Time
}

// RelayClientIdentity creates or returns a named identity on node and returns
// its fingerprint.
func (c *Cluster) RelayClientIdentity(t testing.TB, node, name string) string {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
	return ""
}

// RelayClientOpen opens one leg on node and returns its first answer.
func (c *Cluster) RelayClientOpen(t testing.TB, node string, spec RelayClientLegSpec) RelayClientLeg {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
	return RelayClientLeg{}
}

// RelayClientEvents returns the events a leg received and whether it closed.
func (c *Cluster) RelayClientEvents(t testing.TB, node, leg string) RelayClientEvents {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
	return RelayClientEvents{}
}

// RelayClientPump writes bytes on a joined leg for spec.Duration.
func (c *Cluster) RelayClientPump(t testing.TB, node, leg string, spec RelayClientPumpSpec) {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
}

// RelayClientStats reports the bytes a leg wrote and read.
func (c *Cluster) RelayClientStats(t testing.TB, node, leg string) RelayClientStats {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
	return RelayClientStats{}
}

// RelayClientClose closes a leg.
func (c *Cluster) RelayClientClose(t testing.TB, node, leg string) {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
}
