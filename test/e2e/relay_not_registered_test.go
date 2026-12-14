//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// rtnUnreachableBound is the requirement's five seconds from the link going
	// down to the peer being held unreachable.
	rtnUnreachableBound = 5 * time.Second
	// rtnSendBound bounds a send to an unreachable peer; REQ-agent-messaging-017
	// makes it fail with peer_unreachable within two seconds.
	rtnSendBound = 2 * time.Second
	// rtnObservationSlack covers the poll that sees the peer state.
	rtnObservationSlack = 250 * time.Millisecond
	// rtnRelayName is the entry name in both Brokers' configurations.
	rtnRelayName = "r"
	// rtnSeveralRounds is how many dial rounds B must send while A's
	// re-registration is held, so the test sees it redial repeatedly and not
	// once.
	rtnSeveralRounds = 3
	// rtnRedialBound is how long the test waits for those rounds. Each round
	// waits at most link.reconnect_max before the next and its dial can take up
	// to link.dial_timeout, both from FastTimers, and EventTimeout is the margin
	// a wait adds beyond a product timer. The bound follows the retry schedule,
	// so a slow runner makes the wait longer rather than the dial count smaller.
	rtnRedialBound = rtnSeveralRounds*(harness.FastReconnectMax+harness.FastDialTimeout) + harness.EventTimeout
	// rtnMaxDialsToUnreachable is how many dial requests B may send between A's
	// stop and the first unreachable observation: one round answers the dial as
	// not registered and makes the peer unreachable at once.
	rtnMaxDialsToUnreachable = 2
)

// TestRelayTargetNotRegistered checks REQ-relay-068: A does not listen and is
// registered only at R; B, A's dialer, is registered there too and the link is
// relayed. When A's Broker stops, B holds A unreachable within five seconds,
// with a status detail saying A is not registered at R, and a send fails at
// once. When the relay restarts instead, with A running, B shows A reconnecting
// until the link returns and never unreachable.
func TestRelayTargetNotRegistered(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{
		// B dials through R repeatedly while A is down. A high attempt and
		// per-target dial rate keeps R answering that A is not registered there
		// rather than refusing the round for a limit, which is a different cause.
		ConfigYAML: "limits:\n  attempts_per_minute: 1000000\n  dials_per_target_per_minute: 1000000\n",
	})
	relay.AddUser(t, "alice")
	keyA, _ := relay.IssueKey(t, "alice")
	relay.AddUser(t, "bob")
	keyB, _ := relay.IssueKey(t, "bob")
	rsWaitKeys(t, relay, 2)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	configA := harness.ConfigYAML(harness.FastTimers,
		"broker:\n  listen: \"\"\n")
	relaysA := harness.RelayEntriesYAML(harness.RelayEntry{Name: rtnRelayName, Address: relay.Address(), APIKey: keyA, Register: true})
	rpfStartBroker(t, hostA, configA, relaysA)
	rpfStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rtnRelayName, Address: relay.Address(), APIKey: keyB, Register: true}))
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

	// Stop A's Broker: B holds A unreachable within five seconds, the status
	// detail states that A is not registered at the relay, and a send fails at
	// once with peer_unreachable.
	dialsBefore, err := rtnDialCount(relay.Gateway())
	if err != nil {
		t.Fatalf("counting B's dials before stopping A: %v", err)
	}
	stoppedAt := time.Now()
	if code := hostA.StopBroker(t, syscall.SIGTERM); code != 0 {
		t.Fatalf("stopping A's Broker exited %d", code)
	}
	rtnWaitPeerState(t, opB, "hostA.peer", "unreachable", "target not registered at the relay", relay.Address())
	if took := time.Since(stoppedAt); took > rtnUnreachableBound+rtnObservationSlack {
		t.Fatalf("B held A unreachable after %s, want within %s", took, rtnUnreachableBound)
	}
	// "At once" needs one round: a product that waits for several consecutive
	// not-registered rounds sends more dials before the transition.
	if dialsAfter, err := rtnDialCount(relay.Gateway()); err != nil {
		t.Fatalf("counting B's dials after A became unreachable: %v", err)
	} else if sent := dialsAfter - dialsBefore; sent > rtnMaxDialsToUnreachable {
		t.Fatalf("B sent %d dials before holding A unreachable, want at most %d", sent, rtnMaxDialsToUnreachable)
	}
	// A send from an agent on B to A's agent fails at once with peer_unreachable;
	// the sending session needs an inbox socket, so it is an agent session, not
	// the operator one.
	sender := rjAgent(t, hostB, "sender")
	defer sender.End(t)
	start := time.Now()
	send := sender.Call(t, "send_message", map[string]any{"to": "agentA@hostA.peer", "message": "unreachable"})
	if !send.IsError {
		t.Fatalf("a send to an unreachable peer succeeded: %s", send.Text)
	}
	send.MustCode(t, "peer_unreachable")
	if took := time.Since(start); took > rtnSendBound {
		t.Fatalf("the send to an unreachable peer took %s, want it to fail within %s", took, rtnSendBound)
	}

	// Start A again: the link returns.
	rpfStartBroker(t, hostA, configA)
	rweWaitConnected(t, hostA, "hostB.peer")
	rweWaitConnected(t, hostB, "hostA.peer")

	// Restart the relay with A running, holding A's re-registration on its dial
	// proxy. B's link to A goes down with the restart; while A cannot register,
	// B's dials are answered that A is not registered at the relay, and B must
	// hold A as reconnecting throughout and never as unreachable, because the
	// restart, not a stopped target, is why the peer is unregistered. The test
	// counts the dials B sends through the relay and waits for several rounds
	// rather than sampling a count at a fixed time, so a slow runner makes the
	// wait longer rather than the count smaller.
	proxyA := c.DialProxy(t, "hostA")
	holdA := proxyA.AddRule(harness.DialRule{Targets: []string{relay.Address()}, Action: "hold"})
	relay.Restart(t)
	rtnWaitLinkDown(t, opB, "hostA.peer")
	dialsBefore, err = rtnDialCount(relay.Gateway())
	if err != nil {
		t.Fatalf("counting B's dials before the held window: %v", err)
	}
	sawNotRegistered := false
	harness.EventuallyPoll(t, rtnRedialBound, "B redials A several rounds while A's re-registration is held", func(deadline time.Time) (bool, string) {
		peer, err := rtnListPeers(t, opB, deadline, "hostA.peer")
		if err != nil {
			return false, "listing the peer while A is held from registering: " + err.Error()
		}
		if peer.reachability == "unreachable" {
			t.Fatalf("%s is held unreachable while A's re-registration is held; only a stopped target is unreachable (status %s, detail %q)", "hostA.peer", peer.status, peer.detail)
		}
		if strings.Contains(peer.detail, "target not registered") {
			sawNotRegistered = true
		}
		dialsNow, err := rtnDialCount(relay.Gateway())
		if err != nil {
			return false, "counting B's dials during the held window: " + err.Error()
		}
		rounds := dialsNow - dialsBefore
		return rounds >= rtnSeveralRounds, fmt.Sprintf("B sent %d dials during the held window, want several rounds (at least %d)", rounds, rtnSeveralRounds)
	})
	if !sawNotRegistered {
		t.Fatal("B never stated that A is not registered at the relay while its re-registration was held")
	}

	// Release A's re-registration: the link returns, still with no user action.
	proxyA.RemoveRule(holdA)
	rtnWaitRelayRestartReconnect(t, opB, "hostA.peer")
}

// rtnDialCount counts the POST /v2/dials requests a relay's gateway read.
func rtnDialCount(gateway *harness.TestGateway) (int, error) {
	lines, err := gateway.RequestLinesOK()
	if err != nil {
		return 0, err
	}
	prefix := "POST " + relayproto.PathDials + " "
	n := 0
	for _, line := range lines {
		if strings.HasPrefix(line, prefix) {
			n++
		}
	}
	return n, nil
}

// rtnWaitLinkDown waits until list_brokers shows the named peer's link is no
// longer established.
func rtnWaitLinkDown(t *testing.T, session *harness.Session, alias string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the link to "+alias+" goes down", func() (bool, string) {
		peer, err := rtnListPeers(t, session, time.Now().Add(harness.EventTimeout), alias)
		if err != nil {
			return false, err.Error()
		}
		return peer.linkState != "established", "link state is " + peer.linkState
	})
}

// rtnPeer is one peer's reachability and status detail from list_brokers. The
// status field is one of connected, connectable and not_directly_reachable; the
// reachability record is the connected, reconnecting or unreachable state the
// Broker holds for the peer.
type rtnPeer struct {
	status       string
	reachability string
	linkState    string
	detail       string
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
			return rtnPeer{status: broker.Status, reachability: broker.Reachability, linkState: broker.LinkState, detail: broker.StatusDetail}, nil
		}
	}
	return rtnPeer{}, fmt.Errorf("the peer %s is not listed", alias)
}

// rtnWaitPeerState waits until the named peer's reachability is reachability and
// its status detail states every detail phrase. The wait bound is the
// list_brokers tool bound; the test asserts the requirement's five seconds from
// its own timestamps.
func rtnWaitPeerState(t *testing.T, session *harness.Session, alias, reachability string, details ...string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "list_brokers shows "+alias+" as "+reachability, func(deadline time.Time) (bool, string) {
		peer, err := rtnListPeers(t, session, deadline, alias)
		if err != nil {
			return false, err.Error()
		}
		if peer.reachability != reachability {
			return false, "reachability is " + peer.reachability + " (status " + peer.status + ", detail " + peer.detail + ")"
		}
		for _, detail := range details {
			if !strings.Contains(peer.detail, detail) {
				return false, "detail is " + peer.detail + ", want it to state " + detail
			}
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
			if broker.Reachability == "unreachable" {
				t.Fatalf("%s is held unreachable while the relay restarts; only the stopped target is unreachable", alias)
			}
			return broker.Reachability == "connected", fmt.Sprintf("reachability %s, link state %s", broker.Reachability, broker.LinkState)
		}
		return false, "the peer is not listed"
	})
}
