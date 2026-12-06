//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// rtnUnreachableBound is the requirement's five seconds from the link going
	// down to the peer being held unreachable.
	rtnUnreachableBound = 5 * time.Second
	// rtnSendBound bounds a send to an unreachable peer; REQ-agent-messaging-017
	// makes it return at once.
	rtnSendBound = 5 * time.Second
	// rtnObservationSlack covers the poll that sees the peer state.
	rtnObservationSlack = 250 * time.Millisecond
	// rtnRelayName is the entry name in both Brokers' configurations.
	rtnRelayName = "r"
)

// TestRelayTargetNotRegistered checks REQ-relay-068: A does not listen and is
// registered only at R; B, A's dialer, is registered there too and the link is
// relayed. When A's Broker stops, B holds A unreachable within five seconds with
// a reason saying A is not registered at R, and a send fails at once. When the
// relay restarts instead, with A running, B shows A reconnecting until the link
// returns and never unreachable.
func TestRelayTargetNotRegistered(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay.AddUser(t, "alice")
	keyA, _ := relay.IssueKey(t, "alice")
	relay.AddUser(t, "bob")
	keyB, _ := relay.IssueKey(t, "bob")
	rsWaitKeys(t, relay, 2)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	configA := harness.ConfigYAML(harness.FastTimers,
		"broker:\n  listen: \"\"\n",
		harness.RelayEntriesYAML(harness.RelayEntry{Name: rtnRelayName, Address: relay.Address(), APIKey: keyA, Register: true}))
	rpfStartBroker(t, hostA, configA)
	rpfStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rtnRelayName, Address: relay.Address(), APIKey: keyB, Register: true})))
	rsWaitRegistered(t, relay, 2)
	c.BlockPair(t, "hostA", "hostB")

	opA := rpfOperator(t, hostA)
	defer opA.End(t)
	opB := rpfOperator(t, hostB)
	defer opB.End(t)
	agentA := hostA.StartSession(t, harness.SessionSpec{Name: "agentA", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, agentA, harness.EventTimeout)
	defer agentA.End(t)

	key := rpfCreateKey(t, opA)
	address := rpfAddressAt(t, key, relay.Address())
	r := opB.Call(t, "connect_broker", map[string]any{"address": address, "key": key.Key})
	r.MustOK(t)
	rweWaitConnected(t, hostA, "hostB.peer")
	rweWaitConnected(t, hostB, "hostA.peer")

	// Stop A's Broker: B holds A unreachable within five seconds, the reason
	// names A as not registered at the relay, and a send fails at once.
	stoppedAt := time.Now()
	if code := hostA.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping A's Broker exited %d", code)
	}
	rtnWaitPeerState(t, opB, "hostA.peer", "unreachable", "target not registered at the relay")
	if took := time.Since(stoppedAt); took > rtnUnreachableBound+rtnObservationSlack {
		t.Fatalf("B held A unreachable after %s, want within %s", took, rtnUnreachableBound)
	}
	start := time.Now()
	send := opB.Call(t, "send_message", map[string]any{"to": "agentA@hostA.peer", "message": "unreachable"})
	if !send.IsError {
		t.Fatalf("a send to an unreachable peer succeeded: %s", send.Text)
	}
	if took := time.Since(start); took > rtnSendBound {
		t.Fatalf("the send to an unreachable peer took %s, want it to fail at once", took)
	}

	// Start A again: the link returns.
	rpfStartBroker(t, hostA, configA)
	rweWaitConnected(t, hostA, "hostB.peer")
	rweWaitConnected(t, hostB, "hostA.peer")

	// Restart the relay with A running: one poll from the restart until the link
	// returns fails if A is ever held unreachable, so an unreachable state in
	// any part of the window is seen and a link that returns quickly passes.
	relay.Restart(t)
	rtnWaitRelayRestartReconnect(t, opB, "hostA.peer")
}

// rtnPeer is one peer's status and detail from list_brokers.
type rtnPeer struct {
	status string
	detail string
}

// rtnListPeers calls list_brokers within deadline and returns the named peer.
func rtnListPeers(t *testing.T, session *harness.Session, deadline time.Time, alias string) (rtnPeer, error) {
	t.Helper()
	out, err := rsListBrokers(t, session, deadline)
	if err != nil {
		return rtnPeer{}, err
	}
	for _, broker := range out.Brokers {
		if broker.Alias == alias {
			return rtnPeer{status: broker.Status, detail: broker.StatusDetail}, nil
		}
	}
	return rtnPeer{}, fmt.Errorf("the peer %s is not listed", alias)
}

// rtnWaitPeerState waits until the named peer's status is state and its detail
// states detail. The wait bound is the list_brokers tool bound; the test asserts
// the requirement's five seconds from its own timestamps.
func rtnWaitPeerState(t *testing.T, session *harness.Session, alias, state, detail string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "list_brokers shows "+alias+" as "+state, func(deadline time.Time) (bool, string) {
		peer, err := rtnListPeers(t, session, deadline, alias)
		if err != nil {
			return false, err.Error()
		}
		if peer.status != state {
			return false, "status is " + peer.status + " (" + peer.detail + ")"
		}
		if !strings.Contains(peer.detail, detail) {
			return false, "detail is " + peer.detail + ", want it to state " + detail
		}
		return true, ""
	})
}

// rtnWaitRelayRestartReconnect polls from the relay restart until the link is
// connected, failing if the peer is ever held unreachable during that window.
func rtnWaitRelayRestartReconnect(t *testing.T, session *harness.Session, alias string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, alias+" reconnects after the relay restarts and is never unreachable", func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, session, deadline)
		if err != nil {
			return false, err.Error()
		}
		for _, broker := range out.Brokers {
			if broker.Alias != alias {
				continue
			}
			if broker.Status == "unreachable" {
				t.Fatalf("%s is held unreachable while the relay restarts; only the stopped target is unreachable", alias)
			}
			return broker.LinkState == "established", fmt.Sprintf("status %s, link state %s", broker.Status, broker.LinkState)
		}
		return false, "the peer is not listed"
	})
}
