package harness

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/ctl"
	e2enode "github.com/wangzw/peers/test/e2e/node"
)

// faultyRelayGatewayID names the test gateway the harness starts in front of a
// faulty relay running in gateway mode.
const faultyRelayGatewayID = "faultyrelay"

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
	cluster     *Cluster
	node        string
	addr        string
	gateway     *TestGateway
	stopped     bool
	lastControl ctl.FaultyRelayControlRequest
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
	// DeclineReason is the reason a target's decline stated.
	DeclineReason string
	// Answer is the status and code, closed, or closed at accept.
	Answer string
}

// StartFaultyRelay starts a faulty relay on node and stops it when the test
// ends. Without Gateway the relay listens on Listen itself; with Gateway it
// serves plain HTTP on a loopback port and a test gateway on Listen fronts it.
func (c *Cluster) StartFaultyRelay(t testing.TB, node string, spec FaultyRelaySpec) *FaultyRelay {
	t.Helper()
	if !spec.Gateway {
		res, err := c.control(node).StartFaultyRelay(context.Background(), ctl.FaultyRelayStartRequest{
			Listen:  spec.Listen,
			CertPEM: spec.CertPEM,
			KeyPEM:  spec.KeyPEM,
			Address: spec.Address,
		})
		if err != nil {
			t.Fatalf("harness: node %s: starting the faulty relay: %v", node, err)
			return nil
		}
		f := &FaultyRelay{cluster: c, node: node, addr: res.Addr}
		t.Cleanup(func() { f.Stop(t) })
		return f
	}

	address := spec.Address
	if address == "" {
		_, port, err := net.SplitHostPort(spec.Listen)
		if err != nil || port == "" || port == "0" {
			t.Fatalf("harness: node %s: a faulty relay behind a gateway needs a concrete listen port or Address", node)
			return nil
		}
		address = net.JoinHostPort(c.Addr(node, "net"), port)
	}
	upstream, err := c.control(node).StartFaultyRelay(context.Background(), ctl.FaultyRelayStartRequest{
		Listen:  "127.0.0.1:0",
		Address: address,
	})
	if err != nil {
		t.Fatalf("harness: node %s: starting the faulty relay behind a gateway: %v", node, err)
		return nil
	}
	var leaf *e2enode.Leaf
	if len(spec.CertPEM) > 0 || len(spec.KeyPEM) > 0 {
		leaf = &e2enode.Leaf{CertPEM: spec.CertPEM, KeyPEM: spec.KeyPEM}
	}
	f := &FaultyRelay{cluster: c, node: node, addr: address}
	t.Cleanup(func() { f.Stop(t) })
	gw := c.StartTestGateway(t, node, faultyRelayGatewayID, TestGatewaySpec{
		Listen:   spec.Listen,
		Upstream: upstream.Addr,
		Leaf:     leaf,
	})
	f.addr = gw.Addr()
	f.gateway = gw
	return f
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
	f.control(t, ctl.FaultyRelayControlRequest{Op: "join_to", DialID: dialID, TargetID: targetID})
}

// Tamper flips every bit of the byte at offset in the dialer-to-target
// direction of relayed connections joined later. A negative offset turns
// tampering off.
func (f *FaultyRelay) Tamper(t testing.TB, offset int64) {
	t.Helper()
	f.control(t, ctl.FaultyRelayControlRequest{Op: "tamper", Offset: offset})
}

// RefuseEndpoint answers every later request to endpoint with r. An empty Code
// removes the rule.
func (f *FaultyRelay) RefuseEndpoint(t testing.TB, endpoint string, r FaultyRefusal) {
	t.Helper()
	f.control(t, ctl.FaultyRelayControlRequest{
		Op:               "refuse",
		Endpoint:         endpoint,
		Code:             r.Code,
		Limit:            r.Limit,
		Cause:            r.Cause,
		Detail:           r.Detail,
		CanonicalAddress: r.CanonicalAddress,
		RetryAfterMS:     r.RetryAfter.Milliseconds(),
		Supported:        r.Supported,
		Status:           r.Status,
	})
}

// Redirect answers every later request to endpoint with a 307 to location. An
// empty location removes the rule.
func (f *FaultyRelay) Redirect(t testing.TB, endpoint, location string) {
	t.Helper()
	f.control(t, ctl.FaultyRelayControlRequest{Op: "redirect", Endpoint: endpoint, Location: location})
}

// Endpoints states eps in later dial events, dial answers and accept answers.
// Nil restores the default websocket endpoint.
func (f *FaultyRelay) Endpoints(t testing.TB, eps []FaultyEndpoint) {
	t.Helper()
	var converted []ctl.FaultyEndpoint
	for _, ep := range eps {
		converted = append(converted, ctl.FaultyEndpoint{Protocol: ep.Protocol, URL: ep.URL})
	}
	f.control(t, ctl.FaultyRelayControlRequest{Op: "endpoints", Endpoints: converted})
}

// StateValues states v in place of the relay's own values from now on.
func (f *FaultyRelay) StateValues(t testing.TB, v FaultyValues) {
	t.Helper()
	f.control(t, ctl.FaultyRelayControlRequest{Op: "state_values", User: v.User, Address: v.Address, DialID: v.DialID})
}

// FreshDialerTags gives every dial a dialer tag of its own when on, and a tag
// fixed per presented key otherwise.
func (f *FaultyRelay) FreshDialerTags(t testing.TB, on bool) {
	t.Helper()
	f.control(t, ctl.FaultyRelayControlRequest{Op: "fresh_dialer_tags", On: on})
}

// CloseAtAccept closes every TCP connection accepted afterwards at once.
func (f *FaultyRelay) CloseAtAccept(t testing.TB, on bool) {
	t.Helper()
	f.control(t, ctl.FaultyRelayControlRequest{Op: "close_at_accept", On: on})
}

// AnswerDials makes every later dial answered 200 with the current endpoints at
// once, without notifying the target, when on.
func (f *FaultyRelay) AnswerDials(t testing.TB, on bool) {
	t.Helper()
	f.control(t, ctl.FaultyRelayControlRequest{Op: "answer_dials", On: on})
}

// HoldRegistrations makes every later registration wait, so a state a lost
// registration left behind can be read without racing a fast re-registration,
// until it is turned off again.
func (f *FaultyRelay) HoldRegistrations(t testing.TB, on bool) {
	t.Helper()
	f.control(t, ctl.FaultyRelayControlRequest{Op: "hold_registrations", On: on})
}

// Supersede writes superseded on id's registration and ends its stream,
// reporting false when there is none.
func (f *FaultyRelay) Supersede(t testing.TB, id string) bool {
	t.Helper()
	return f.control(t, ctl.FaultyRelayControlRequest{Op: "supersede", ID: id}).OK
}

// Registered reports whether id has an open registration.
func (f *FaultyRelay) Registered(t testing.TB, id string) bool {
	t.Helper()
	return f.control(t, ctl.FaultyRelayControlRequest{Op: "registered", ID: id}).OK
}

// InvalidateKey writes key_invalid with code on every registration of apiKey,
// closes the relayed connections it takes part in and answers its later
// requests with code. It reports false when no request ever presented the key.
func (f *FaultyRelay) InvalidateKey(t testing.TB, apiKey string, code relayproto.Code) bool {
	t.Helper()
	return f.control(t, ctl.FaultyRelayControlRequest{Op: "invalidate_key", APIKey: apiKey, Code: string(code)}).OK
}

// CloseRelayed closes every relayed connection notified on the registration of
// id with code and returns how many.
func (f *FaultyRelay) CloseRelayed(t testing.TB, id string, code relayproto.CloseCode) int {
	t.Helper()
	return f.control(t, ctl.FaultyRelayControlRequest{Op: "close_relayed", ID: id, CloseCode: uint16(code)}).Count
}

// Legs lists every request and data connection in arrival order.
func (f *FaultyRelay) Legs(t testing.TB) []FaultyRelayLeg {
	t.Helper()
	res, err := f.cluster.control(f.node).FaultyRelayLegs(context.Background())
	if err != nil {
		t.Fatalf("harness: node %s: reading the faulty relay's legs: %v", f.node, err)
		return nil
	}
	legs := make([]FaultyRelayLeg, 0, len(res.Legs))
	for _, leg := range res.Legs {
		legs = append(legs, FaultyRelayLeg{
			At:            leg.At,
			Remote:        leg.Remote,
			Kind:          leg.Kind,
			APIKey:        leg.APIKey,
			RendezvousID:  leg.RendezvousID,
			DeclineReason: leg.DeclineReason,
			Answer:        leg.Answer,
		})
	}
	return legs
}

// Stop stops the faulty relay. It also runs from the test cleanup.
func (f *FaultyRelay) Stop(t testing.TB) {
	t.Helper()
	if f.stopped {
		return
	}
	f.stopped = true
	if err := f.cluster.control(f.node).StopFaultyRelay(context.Background()); err != nil {
		t.Fatalf("harness: node %s: stopping the faulty relay: %v", f.node, err)
	}
}

// control applies one control to the relay and fails the test on an error.
func (f *FaultyRelay) control(t testing.TB, req ctl.FaultyRelayControlRequest) ctl.FaultyRelayControlResult {
	t.Helper()
	f.lastControl = req
	res, err := f.cluster.control(f.node).FaultyRelayControl(context.Background(), req)
	if err != nil {
		t.Fatalf("harness: node %s: controlling the faulty relay: %v", f.node, err)
	}
	return res
}
