package relaytest

import (
	"crypto/x509"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/relayproto"
)

// Options configures a fake relay.
type Options struct {
	// Hosts are the names and IP addresses in the relay's certificate; nil
	// means 127.0.0.1.
	Hosts []string
	// SelfSigned makes the relay present a self-signed leaf naming its hosts,
	// signed by its own key.
	SelfSigned bool
	// Manual delivers every request to Next instead of the engine.
	Manual bool
	// Users are the relay users the relay accepts; nil accepts every key as a
	// relay user with the default limits.
	Users []User
	// Durations overrides the engine's timeouts a test needs; a zero field
	// keeps its engine default.
	Durations Durations
}

// User is one relay user the fake relay knows.
type User struct {
	// Name is the relay user's name.
	Name string
	// Keys are the user's API keys.
	Keys []Key
	// Limits is the user's limits; a zero field keeps its engine default.
	Limits Limits
}

// Key is one relay API key of a user.
type Key struct {
	// ID is the key's id.
	ID string
	// Secret is the key the Broker presents as its bearer credential.
	Secret string
	// State is the state of the key and its relay user.
	State KeyState
}

// KeyState is the state of a key and its relay user.
type KeyState int

// The key states.
const (
	// KeyValid is a key the relay accepts.
	KeyValid KeyState = iota
	// KeyRevoked is a key the relay marks revoked.
	KeyRevoked
	// UserDisabled is a valid key of a disabled relay user.
	UserDisabled
)

// Limits are the limits in force for one relay user.
type Limits struct {
	// Registrations is the number of live registrations the user may hold.
	Registrations int
	// RelayedConnections is the number of relayed connections the user may hold.
	RelayedConnections int
	// ControlConnections is the number of control-plane connections the user
	// may hold; zero means four times Registrations.
	ControlConnections int
	// AttemptsPerMinute is the number of registration and dial requests the
	// user may make in any 60 seconds.
	AttemptsPerMinute int
	// DialsPerTargetPerMinute is the number of dials the user may make to one
	// rendezvous id in any 60 seconds.
	DialsPerTargetPerMinute int
	// Bandwidth is the rate, in bytes per second, at which the user's sending
	// sides may forward data.
	Bandwidth int64
	// Quota is the payload bytes the user may send in one quota period; zero
	// means no quota.
	Quota int64
	// QuotaPeriod is the calendar period Quota covers.
	QuotaPeriod QuotaPeriod
}

// QuotaPeriod is the calendar period a relay user's traffic quota covers.
type QuotaPeriod string

// The quota periods.
const (
	// QuotaDay is a calendar day, from 00:00 UTC.
	QuotaDay QuotaPeriod = "day"
	// QuotaWeek is a calendar week, from Monday 00:00 UTC.
	QuotaWeek QuotaPeriod = "week"
	// QuotaMonth is a calendar month, from the first day 00:00 UTC.
	QuotaMonth QuotaPeriod = "month"
)

// Durations are the engine timeouts a test may shorten.
type Durations struct {
	// HeartbeatInterval is the interval of a registration stream's heartbeats.
	HeartbeatInterval time.Duration
	// RegistrationTimeout ends a registration after this long without a
	// keepalive.
	RegistrationTimeout time.Duration
	// AcceptTimeout bounds the time a target has to answer a dial notification.
	AcceptTimeout time.Duration
	// TokenLifetime is how long a data-connection token lives.
	TokenLifetime time.Duration
	// PairTimeout bounds how long one data connection waits for its peer.
	PairTimeout time.Duration
	// IdleTimeout ends a relayed connection with no payload byte.
	IdleTimeout time.Duration
}

// Request is one request the fake relay received, with its credentials
// redacted.
type Request struct {
	// Method is the request method.
	Method string
	// Path is the request path, without the query.
	Path string
	// Query is the request's query, with a token's value redacted.
	Query url.Values
	// Header is the request's headers, with the Authorization value redacted.
	Header http.Header
	// HasKey reports whether the request carried a relay API key.
	HasKey bool
	// HasToken reports whether the request carried a data-plane token.
	HasToken bool
}

// RawRequest is one request handed to a test in manual mode.
type RawRequest struct {
	req *http.Request
	w   http.ResponseWriter
}

// Request returns the raw request.
func (r *RawRequest) Request() *http.Request { return r.req }

// Response returns the writer that answers the request.
func (r *RawRequest) Response() http.ResponseWriter { return r.w }

// Close ends the exchange without an answer.
func (r *RawRequest) Close() {}

// Relay is a fake relay listening on a loopback port. New registers its Close
// with the test's cleanup.
type Relay struct {
	srv       *relayServer
	closeOnce sync.Once
}

// New starts a fake relay and closes it at t's cleanup. It listens on
// 127.0.0.1 at a port the operating system chooses and serves a certificate
// for opts.Hosts, or for 127.0.0.1 when Hosts is nil; SelfSigned replaces the
// test authority with a self-signed leaf.
func New(t testing.TB, opts Options) *Relay {
	t.Helper()
	r := &Relay{srv: newRelayServer(opts)}
	t.Cleanup(r.Close)
	return r
}

// Addr returns the relay's canonical host:port.
func (r *Relay) Addr() string { return "" }

// RootCAs returns the pool that trusts the relay's certificate chain. It is
// empty for a self-signed relay.
func (r *Relay) RootCAs() *x509.CertPool { return nil }

// CAPEM returns the PEM encoding of the authority that signed the relay's
// certificate, or of the self-signed leaf, so a test can install it where its
// client reads roots.
func (r *Relay) CAPEM() []byte { return nil }

// Close stops the relay and closes every connection it accepted. It is
// idempotent.
func (r *Relay) Close() {
	r.closeOnce.Do(func() { r.srv.close() })
}

// Registered reports whether a registration for the rendezvous id is live.
func (r *Relay) Registered(id string) bool { return false }

// WaitRegistered waits until the rendezvous id has a live registration. It
// fails t after 30 seconds.
func (r *Relay) WaitRegistered(t testing.TB, id string) { t.Helper() }

// Requests returns every request the relay received, in arrival order, with
// credentials redacted.
func (r *Relay) Requests() []Request { return nil }

// WaitRequests waits until n requests have been received and returns their
// records in arrival order. It fails t after 30 seconds.
func (r *Relay) WaitRequests(t testing.TB, n int) []Request {
	t.Helper()
	return nil
}

// Next returns the next request handed to the test in manual mode. It fails t
// after 30 seconds.
func (r *Relay) Next(t testing.TB) *RawRequest {
	t.Helper()
	return nil
}

// RefuseNext makes the relay refuse the next request to path with body. The
// endpoint answers the status the body's code names.
func (r *Relay) RefuseNext(path string, body relayproto.ErrorBody) {}

// WrongFormNext makes the next answer to path carry value in the top-level
// JSON field named by field, whatever the field's real form is.
func (r *Relay) WrongFormNext(path, field string, value any) {}

// RedirectNext makes the relay answer the next request to path with a 307
// redirect to location.
func (r *Relay) RedirectNext(path, location string) {}

// OversizeHeadersNext makes the next answer to path carry response headers
// about size bytes long.
func (r *Relay) OversizeHeadersNext(path string, size int) {}

// OversizeBodyNext makes the next answer to path carry a body of size bytes.
func (r *Relay) OversizeBodyNext(path string, size int) {}

// StallRegistrations stops the heartbeats of every registration stream open
// now and keeps their connections open. Streams opened later are unaffected.
func (r *Relay) StallRegistrations() {}

// HoldNextDialAnswer holds the answer to the next dial until the returned
// function is called.
func (r *Relay) HoldNextDialAnswer() func() { return func() {} }

// DropNextDialEvent delivers the next dial's answer but sends no dial
// notification to the target.
func (r *Relay) DropNextDialEvent() {}

// SetDialEndpoints makes the next dial's answer and its dial notification state
// endpoints, whatever protocol and host they name.
func (r *Relay) SetDialEndpoints(endpoints ...relayproto.Endpoint) {}

// Supersede sends a superseded event on the registration for the rendezvous id
// and closes it, reporting whether a registration existed.
func (r *Relay) Supersede(id string) bool { return false }

// SetUsers replaces the relay users, their keys and their limits. It adopts the
// new set through the engine, so counters of a removed user are dropped.
func (r *Relay) SetUsers(users ...User) {}

// SetKeyState sets the state of one key, adopting the change through the
// engine, so an open data connection of the key closes with the matching code.
func (r *Relay) SetKeyState(user, keyID string, state KeyState) {}

// CloseDataConnections closes every spliced data connection with the close code
// and reason.
func (r *Relay) CloseDataConnections(code int, reason string) {}

// Restart closes the relay and starts a new one on the same address for the
// same hosts. Registrations and connections drop, and tokens and dials issued
// before the restart are refused.
func (r *Relay) Restart(t testing.TB) { t.Helper() }
