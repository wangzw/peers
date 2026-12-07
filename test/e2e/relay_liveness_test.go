//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// rlvHeartbeatInterval is relay.heartbeat_interval's default, 15s in
	// relayserver.DefaultConfig, which the relay states in its registered
	// event.
	rlvHeartbeatInterval = 15 * time.Second
	// rlvKeepaliveInterval is link.keepalive_interval's default, 15s: the
	// Broker sends a keepalive request this often.
	rlvKeepaliveInterval = 15 * time.Second
	// rlvKeepaliveBound leaves the first keepalive interval plus EventTimeout.
	rlvKeepaliveBound = rlvKeepaliveInterval + harness.EventTimeout
	// rlvLostAfter is the Broker's rule: three heartbeat intervals without an
	// event make the registration lost.
	rlvLostAfter = 3 * rlvHeartbeatInterval
	// rlvStateBound is rlvLostAfter plus EventTimeout for scheduling slack.
	rlvStateBound = rlvLostAfter + harness.EventTimeout
	// rlvRegistrationTimeout is relay.registration_timeout's default, 45s in
	// relayserver.DefaultConfig: the relay ends a registration that sends no
	// keepalive for this long, so a dial naming it is refused "target not
	// registered at the relay" only after it.
	rlvRegistrationTimeout = 45 * time.Second
	// rlvDialRefusalBound is rlvRegistrationTimeout plus EventTimeout.
	rlvDialRefusalBound = rlvRegistrationTimeout + harness.EventTimeout
)

// TestRelayRegistrationLiveness checks REQ-relay-072 and the silent-stream case
// of REQ-relay-012: a gateway that keeps a registered Broker's connections open
// while forwarding nothing makes the Broker treat the registration as lost
// within three heartbeat intervals, makes the relay end it at
// relay.registration_timeout so a dial is refused, and resumes both once
// forwarding resumes without user action.
func TestRelayRegistrationLiveness(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	c.TrustCA(t, "hostA", ca.CertPEM())
	c.TrustCA(t, "hostB", ca.CertPEM())

	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay1.AddUser(t, "alice")
	key, _ := relay1.IssueKey(t, "alice")
	relay1.AddUser(t, "bob")
	keyB, _ := relay1.IssueKey(t, "bob")
	rsWaitKeys(t, relay1, 2)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	rpfStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay1.Address(), APIKey: key, Register: true},
	)))
	rpfStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay1.Address(), APIKey: keyB, Register: false},
	)))
	opA := rpfOperator(t, hostA)
	defer opA.End(t)
	rsWaitState(t, opA, "r", rsRegistered)

	// Wait for a keepalive request so the connection it rides is open when the
	// stall takes every open connection: the gateway stalls the connections
	// open at the call, not ones opened later.
	harness.Eventually(t, rlvKeepaliveBound, "the Broker sends its first keepalive", func() (bool, string) {
		lines, err := relay1.Gateway().RequestLinesOK()
		if err != nil {
			return false, err.Error()
		}
		for _, line := range lines {
			if strings.Contains(line, "/keepalive") {
				return true, ""
			}
		}
		return false, fmt.Sprintf("%d request lines", len(lines))
	})

	stall := relay1.Gateway().Stall(t, harness.TestGatewayMatch{})
	// The Broker's next attempt to register opens a new connection, which the
	// gateway stall does not hold; a hold rule on the dial proxy stops every new
	// dial to the relay for the whole window.
	proxy := c.DialProxy(t, "hostA")
	dialHold := proxy.AddRule(harness.DialRule{Targets: []string{relay1.Address()}, Action: "hold"})
	rlvWaitState(t, opA, "r", rsRegistering, "after three heartbeat intervals")
	rlvWaitNoRegistration(t, relay1)

	// The relay has ended the registration, so a dial naming it is refused.
	opB := rpfOperator(t, hostB)
	defer opB.End(t)
	pairing := rpfCreateKey(t, opA)
	address := rpfAddressAt(t, pairing, relay1.Address())
	res := opB.Call(t, "connect_broker", map[string]any{"address": address, "key": pairing.Key})
	if !res.IsError {
		t.Fatalf("the dial reached a registration the relay ended: %s", res.Text)
	}
	if !strings.Contains(res.Text, "target not registered at the relay") {
		t.Fatalf("the dial result %q does not state %q", res.Text, "target not registered at the relay")
	}

	proxy.RemoveRule(dialHold)
	relay1.Gateway().Unstall(t, stall)
	rlvWaitState(t, opA, "r", rsRegistered, "after forwarding resumes")
	rlvWaitOneRegistration(t, relay1)

	// A dial reaches A through the relay again, with no change to A.
	pairing = rpfCreateKey(t, opA)
	address = rpfAddressAt(t, pairing, relay1.Address())
	res = opB.Call(t, "connect_broker", map[string]any{"address": address, "key": pairing.Key})
	res.MustOK(t)
}

// rlvWaitState waits within rlvStateBound until list_brokers shows the named
// relay in state.
func rlvWaitState(t *testing.T, session *harness.Session, name, state, why string) {
	t.Helper()
	harness.Eventually(t, rlvStateBound, "list_brokers shows relay "+name+" as "+state+" "+why, func() (bool, string) {
		r := session.Call(t, "list_brokers", nil) // eventually-call-allow: the relay state is read from a live Broker inside this wait
		r.MustOK(t)
		out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
		if err != nil {
			t.Fatalf("decoding list_brokers: %v", err)
		}
		for _, relay := range out.Relays {
			if relay.Name != name {
				continue
			}
			if relay.State != state {
				return false, fmt.Sprintf("state is %q (%s), want %q", relay.State, relay.Detail, state)
			}
			return true, ""
		}
		return false, "the relay is not listed"
	})
}

// rlvWaitNoRegistration waits within rlvDialRefusalBound until the relay ends
// the registration that receives no keepalive.
func rlvWaitNoRegistration(t *testing.T, relay *harness.RelayNode) {
	t.Helper()
	harness.Eventually(t, rlvDialRefusalBound, "the relay ends the registration", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations == 0, fmt.Sprintf("%d registrations, want 0", status.Registrations)
	})
}

// rlvWaitOneRegistration waits within rlvStateBound until the relay counts the
// Broker's registration again.
func rlvWaitOneRegistration(t *testing.T, relay *harness.RelayNode) {
	t.Helper()
	harness.Eventually(t, rlvStateBound, "the relay counts the registration again", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations >= 1, fmt.Sprintf("%d registrations", status.Registrations)
	})
}
