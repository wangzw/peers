package harness

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/test/e2e/ctl"
)

// FaultyRelaySpec describes the faulty relay to start on a node.
type FaultyRelaySpec struct {
	// Listen is the TCP address the faulty relay accepts connections on.
	Listen string
	// CertPEM and KeyPEM are the certificate the faulty relay presents.
	CertPEM, KeyPEM []byte
}

// FaultyRelay is a faulty relay running on a node.
type FaultyRelay struct {
	cluster *Cluster
	node    string
	addr    string
	stopped bool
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
	// Answer is the relay's answer.
	Answer string
}

// StartFaultyRelay starts a faulty relay on node and stops it when the test
// ends.
func (c *Cluster) StartFaultyRelay(t testing.TB, node string, spec FaultyRelaySpec) *FaultyRelay {
	t.Helper()
	res, err := c.control(node).StartFaultyRelay(context.Background(), ctl.FaultyRelayStartRequest{
		Listen:  spec.Listen,
		CertPEM: spec.CertPEM,
		KeyPEM:  spec.KeyPEM,
	})
	if err != nil {
		t.Fatalf("harness: node %s: starting the faulty relay: %v", node, err)
		return nil
	}
	f := &FaultyRelay{cluster: c, node: node, addr: res.Addr}
	t.Cleanup(func() { f.Stop(t) })
	return f
}

// Addr returns the address the faulty relay listens on.
func (f *FaultyRelay) Addr() string { return f.addr }

// JoinTo offers dials naming dialID to targetID's registration. An empty
// targetID removes the rule.
func (f *FaultyRelay) JoinTo(t testing.TB, dialID, targetID string) {
	f.control(t, ctl.FaultyRelayControlRequest{Op: "join_to", DialID: dialID, TargetID: targetID})
}

// Tamper flips every bit of the byte at offset in the dialer-to-target
// direction of relayed connections joined later. A negative offset turns
// tampering off.
func (f *FaultyRelay) Tamper(t testing.TB, offset int64) {
	f.control(t, ctl.FaultyRelayControlRequest{Op: "tamper", Offset: offset})
}

// Refuse answers every later leg of kind with reason and closes it. The
// unspecified reason removes the rule.
func (f *FaultyRelay) Refuse(t testing.TB, kind string, reason relaypb.RefuseReason, retryAfter time.Duration) {
	f.control(t, ctl.FaultyRelayControlRequest{
		Op:           "refuse",
		Kind:         kind,
		Reason:       int32(reason),
		RetryAfterMS: retryAfter.Milliseconds(),
	})
}

// CloseAtAccept closes every TCP connection accepted afterwards at once,
// before TLS.
func (f *FaultyRelay) CloseAtAccept(t testing.TB, on bool) {
	f.control(t, ctl.FaultyRelayControlRequest{Op: "close_at_accept", On: on})
}

// Supersede sends Superseded on id's current registration leg and closes it.
func (f *FaultyRelay) Supersede(t testing.TB, id string) bool {
	return f.control(t, ctl.FaultyRelayControlRequest{Op: "supersede", ID: id}).OK
}

// Registered reports whether id has a current registration.
func (f *FaultyRelay) Registered(t testing.TB, id string) bool {
	return f.control(t, ctl.FaultyRelayControlRequest{Op: "registered", ID: id}).OK
}

// Legs lists every accepted connection in arrival order.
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
			At:           leg.At,
			Remote:       leg.Remote,
			Kind:         leg.Kind,
			APIKey:       leg.APIKey,
			RendezvousID: leg.RendezvousID,
			Answer:       leg.Answer,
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

func (f *FaultyRelay) control(t testing.TB, req ctl.FaultyRelayControlRequest) ctl.FaultyRelayControlResult {
	t.Helper()
	res, err := f.cluster.control(f.node).FaultyRelayControl(context.Background(), req)
	if err != nil {
		t.Fatalf("harness: node %s: controlling the faulty relay: %v", f.node, err)
	}
	return res
}
