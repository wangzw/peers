package node

import (
	"crypto/tls"
	"errors"
	"time"

	"github.com/wangzw/peers/relayproto"
)

// FaultyRelaySpec describes one faulty relay to start.
type FaultyRelaySpec struct {
	// Listen is the TCP address to accept connections on.
	Listen string
	// Cert is the certificate every connection is presented; empty serves
	// plain HTTP/1.1.
	Cert tls.Certificate
	// Address is the canonical address the relay states in its answers;
	// empty uses the bound listen address.
	Address string
	// LogPath receives one line per leg; empty writes no log.
	LogPath string
}

// FaultyRefusal is one refusal rule a faulty relay answers with.
type FaultyRefusal struct {
	// Code is the error code; empty removes the rule.
	Code string
	// Limit, Cause, Detail and CanonicalAddress are written as given.
	Limit, Cause, Detail, CanonicalAddress string
	// RetryAfter is the wait the refusal states.
	RetryAfter time.Duration
	// Supported is written as the supported versions when not nil.
	Supported []int
	// Status is the HTTP status; zero takes the status of Code.
	Status int
}

// FaultyEndpoint is one data-plane endpoint a dial answer, accept answer or
// dial event states.
type FaultyEndpoint struct {
	// Protocol is the endpoint's protocol name.
	Protocol string
	// URL is the endpoint's URL.
	URL string
}

// FaultyValues are values a faulty relay states in place of its own. An empty
// field restores the relay's own value.
type FaultyValues struct {
	// User replaces the relay user in GET /v2/me.
	User string
	// Address replaces the canonical address in registered, GET /v2/me and the
	// dial answer.
	Address string
	// DialID replaces the dial id stated in dial events and dial answers.
	DialID string
}

// FaultyRelayLeg is one request or data connection the faulty relay handled.
type FaultyRelayLeg struct {
	// At is the request's arrival time.
	At time.Time
	// Remote is the TCP peer.
	Remote string
	// Kind is the endpoint name, or none for a connection that sent no complete
	// request.
	Kind string
	// APIKey is the bearer key presented; empty for connect.
	APIKey string
	// RendezvousID is the id a registration or dial named.
	RendezvousID string
	// Answer is the status and code, closed, or closed at accept.
	Answer string
}

// FaultyRelayControl is one control applied through the version 1 dispatch
// that the control interface still calls.
type FaultyRelayControl struct {
	// Op names the control.
	Op string
	// DialID and TargetID are the ids of a join_to rule.
	DialID, TargetID string
	// Offset is the tamper offset; a negative value turns tampering off.
	Offset int64
	// Kind, Reason and RetryAfter name a version 1 refusal.
	Kind       string
	Reason     int32
	RetryAfter time.Duration
	// On turns close_at_accept on or off.
	On bool
	// ID names the registration supersede and registered act on.
	ID string
}

// FaultyRelay is a scripted relay of relay protocol version 2 that can
// misbehave on demand.
type FaultyRelay struct{}

// StartFaultyRelay reports that the version 2 relay is not implemented yet.
func StartFaultyRelay(spec FaultyRelaySpec) (*FaultyRelay, error) {
	return nil, errors.New("node: faulty relay: relay protocol version 2 is not implemented")
}

// Addr returns the address the faulty relay listens on.
func (f *FaultyRelay) Addr() string { return "" }

// JoinTo offers dials naming dialID to targetID's registration. An empty
// targetID removes the rule.
func (f *FaultyRelay) JoinTo(dialID, targetID string) {}

// Tamper flips every bit of the byte at offset in the dialer-to-target
// direction of relayed connections spliced later. A negative offset turns
// tampering off.
func (f *FaultyRelay) Tamper(offset int64) {}

// Refuse answers every later request to endpoint with r. An empty Code removes
// the rule.
func (f *FaultyRelay) Refuse(endpoint string, r FaultyRefusal) error { return nil }

// Redirect answers every later request to endpoint with a 307 to location. An
// empty location removes the rule.
func (f *FaultyRelay) Redirect(endpoint, location string) error { return nil }

// Endpoints states eps in later dial events, dial answers and accept answers.
// Nil restores the default websocket endpoint.
func (f *FaultyRelay) Endpoints(eps []FaultyEndpoint) {}

// StateValues states v in place of the relay's own values from now on.
func (f *FaultyRelay) StateValues(v FaultyValues) {}

// FreshDialerTags gives every dial a dialer tag of its own when on, and a tag
// fixed per presented key otherwise.
func (f *FaultyRelay) FreshDialerTags(on bool) {}

// CloseAtAccept closes every TCP connection right after accept when on.
func (f *FaultyRelay) CloseAtAccept(on bool) {}

// Supersede writes superseded on the registration of rendezvous id and ends
// its stream, reporting false when there is none.
func (f *FaultyRelay) Supersede(id string) bool { return false }

// Registered reports whether id has an open registration.
func (f *FaultyRelay) Registered(id string) bool { return false }

// InvalidateKey writes key_invalid with code on every registration of apiKey,
// closes the relayed connections it takes part in with 4002, and answers its
// later requests with code. It reports false when no request ever presented the
// key.
func (f *FaultyRelay) InvalidateKey(apiKey string, code relayproto.Code) bool { return false }

// CloseRelayed closes every relayed connection notified on the registration of
// id with code and its reason string on both sides, returning how many.
func (f *FaultyRelay) CloseRelayed(id string, code relayproto.CloseCode) int { return 0 }

// Legs lists every request and data connection in arrival order.
func (f *FaultyRelay) Legs() []FaultyRelayLeg { return nil }

// issuedDialIDs lists the dial ids the relay issued. A test uses it to accept
// a dial whose stated id StateValues replaces.
func (f *FaultyRelay) issuedDialIDs() []string { return nil }

// Control applies one control through the version 1 dispatch.
func (f *FaultyRelay) Control(req FaultyRelayControl) (bool, error) { return false, nil }

// Close stops the relay and closes every connection. It is idempotent.
func (f *FaultyRelay) Close() error { return nil }
