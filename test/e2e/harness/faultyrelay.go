package harness

import (
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/relayproto"
)

// FaultyRelaySpec describes the faulty relay to start on a node.
type FaultyRelaySpec struct {
	// Listen is the address the faulty relay serves on. Without Gateway it is
	// the relay's own TCP address; with Gateway it is the test gateway's TLS
	// address.
	Listen string
	// CertPEM and KeyPEM are the certificate the faulty relay presents, or the
	// gateway's leaf when Gateway is set; empty serves plain HTTP or issues a
	// leaf from Cluster.CA for the gateway.
	CertPEM, KeyPEM []byte
	// Address is the canonical address the relay states; empty uses the
	// default of the relay's mode.
	Address string
	// Gateway puts a test gateway on Listen in front of the relay, which then
	// serves plain HTTP on a loopback port.
	Gateway bool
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

// FaultyRelay is a faulty relay running on a node, optionally behind a test
// gateway.
type FaultyRelay struct {
	cluster *Cluster
	node    string
	addr    string
	gateway *TestGateway
	stopped bool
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

// StartFaultyRelay starts a faulty relay on node and stops it when the test
// ends.
func (c *Cluster) StartFaultyRelay(t testing.TB, node string, spec FaultyRelaySpec) *FaultyRelay {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
	return nil
}

// Addr returns the address the faulty relay is reached at: its own listen
// address, or the gateway's when Gateway is set.
func (f *FaultyRelay) Addr() string { return f.addr }

// Gateway returns the test gateway in front of the relay, or nil without
// Gateway.
func (f *FaultyRelay) Gateway() *TestGateway { return f.gateway }

// JoinTo offers dials naming dialID to targetID's registration. An empty
// targetID removes the rule.
func (f *FaultyRelay) JoinTo(t testing.TB, dialID, targetID string) {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
}

// Tamper flips every bit of the byte at offset in the dialer-to-target
// direction of relayed connections joined later. A negative offset turns
// tampering off.
func (f *FaultyRelay) Tamper(t testing.TB, offset int64) {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
}

// Refuse answers every later leg of kind with reason and closes it. It is the
// retained version 1 control, which relay protocol version 2 no longer has.
func (f *FaultyRelay) Refuse(t testing.TB, kind string, reason relaypb.RefuseReason, retryAfter time.Duration) {
	t.Helper()
	t.Fatalf("harness: Refuse is a relay protocol version 1 facility")
}

// RefuseEndpoint answers every later request to endpoint with r. An empty Code
// removes the rule.
func (f *FaultyRelay) RefuseEndpoint(t testing.TB, endpoint string, r FaultyRefusal) {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
}

// Redirect answers every later request to endpoint with a 307 to location. An
// empty location removes the rule.
func (f *FaultyRelay) Redirect(t testing.TB, endpoint, location string) {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
}

// Endpoints states eps in later dial events, dial answers and accept answers.
// Nil restores the default websocket endpoint.
func (f *FaultyRelay) Endpoints(t testing.TB, eps []FaultyEndpoint) {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
}

// StateValues states v in place of the relay's own values from now on.
func (f *FaultyRelay) StateValues(t testing.TB, v FaultyValues) {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
}

// FreshDialerTags gives every dial a dialer tag of its own when on, and a tag
// fixed per presented key otherwise.
func (f *FaultyRelay) FreshDialerTags(t testing.TB, on bool) {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
}

// CloseAtAccept closes every TCP connection accepted afterwards at once.
func (f *FaultyRelay) CloseAtAccept(t testing.TB, on bool) {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
}

// Supersede writes superseded on id's registration and ends its stream,
// reporting false when there is none.
func (f *FaultyRelay) Supersede(t testing.TB, id string) bool {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
	return false
}

// Registered reports whether id has an open registration.
func (f *FaultyRelay) Registered(t testing.TB, id string) bool {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
	return false
}

// InvalidateKey writes key_invalid with code on every registration of apiKey,
// closes the relayed connections it takes part in and answers its later
// requests with code. It reports false when no request ever presented the key.
func (f *FaultyRelay) InvalidateKey(t testing.TB, apiKey string, code relayproto.Code) bool {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
	return false
}

// CloseRelayed closes every relayed connection notified on the registration of
// id with code and returns how many.
func (f *FaultyRelay) CloseRelayed(t testing.TB, id string, code relayproto.CloseCode) int {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
	return 0
}

// Legs lists every request and data connection in arrival order.
func (f *FaultyRelay) Legs(t testing.TB) []FaultyRelayLeg {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
	return nil
}

// Stop stops the faulty relay. It also runs from the test cleanup.
func (f *FaultyRelay) Stop(t testing.TB) {
	t.Helper()
	t.Fatalf("harness: the version 2 relay tools are not implemented yet")
}
