//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// rsRelayConfig returns the Broker configuration and the relays file that
// register at the relay and run with the short grace this file's cases start
// under.
func rsRelayConfig(entry harness.RelayEntry) (string, string) {
	return harness.ConfigYAML(harness.FastTimers,
			fmt.Sprintf("link:\n  reconnect_grace: %s\n", rsGrace)),
		harness.RelayEntriesYAML(entry)
}

// rsRelayWaitReconnected waits until both sides report the relayed link
// connected and each session lists the other again.
func rsRelayWaitReconnected(t *testing.T, hostA, hostB *harness.Node, a1, b1 *harness.Session) {
	t.Helper()
	harness.Eventually(t, srRelinkBound, "both sides report the link connected", func() (bool, string) {
		if !srPeerConnected(t, hostA, "hostB.peer") || !srPeerConnected(t, hostB, "hostA.peer") {
			return false, "a side reports the link not connected"
		}
		return true, ""
	})
	srWaitRoster(t, a1, "a1", b1, "b1")
}

// TestReachabilityRelayed covers the same sends and lists as
// TestReachabilitySends over a link carried by a relay: a reconnecting relayed
// link is still addressable within the send budget in both directions, a stopped
// relay leaves a budget that runs out before the request was written reporting
// peer_unreachable, a stalled forwarder on an established link reports
// delivery_unknown, a link that never establishes because direct attempts are
// held and relay attempts are refused reports peer_unreachable, and a stalled
// forwarder keeps every send within its hard cap. It calls no t.Parallel, so it
// runs serially beside top-relay's parallel tests: a measured local run took
// 93.6 s of the shard's measured 310 s.
func TestReachabilityRelayed(t *testing.T) {
	c := harness.Up(t, harness.TopoRelay(2, 1))
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay.AddUser(t, "alice")
	aKey, _ := relay.IssueKey(t, "alice")
	relay.AddUser(t, "bob")
	bKey, _ := relay.IssueKey(t, "bob")
	rsWaitKeys(t, relay, 2)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	configA, relaysA := rsRelayConfig(relay.Entry("r", aKey, true))
	rstStartBroker(t, hostA, configA, relaysA)
	configB, relaysB := rsRelayConfig(relay.Entry("r", bKey, false))
	rstStartBroker(t, hostB, configB, relaysB)
	rsWaitRegistered(t, relay, 1)

	opA, opB := rstOperator(t, hostA), rstOperator(t, hostB)
	defer opA.End(t)
	defer opB.End(t)

	bProxy := c.DialProxy(t, "hostB")
	key := rstCreateKey(t, opA)
	directA := rstDirectAddress(t, key)
	relayA := rstRelayAddress(t, key)
	// A's direct address is advertised but drops the dial, so B reaches A only
	// through the relay.
	bProxy.AddRule(harness.DialRule{Targets: []string{directA}, Action: "hold"})

	opB.Call(t, "connect_broker", map[string]any{"address": relayA, "key": key.Key}).MustOK(t)
	harness.Eventually(t, harness.EventTimeout, "both sides report the relayed link connected", func() (bool, string) {
		if !srPeerConnected(t, hostA, "hostB.peer") || !srPeerConnected(t, hostB, "hostA.peer") {
			return false, "a side reports the link not connected"
		}
		return true, ""
	})
	rpkWaitPath(t, harness.EventTimeout, opB, "hostA.peer", "relayed", relay.Address())

	a1 := srSession(t, hostA, "a1")
	b1 := srSession(t, hostB, "b1")
	defer a1.End(t)
	defer b1.End(t)
	srWaitRoster(t, a1, "a1", b1, "b1")

	// B dials A through the relay, so B is the dialer.

	t.Run("REQ-agent-messaging-102 relayed link returns within the budget", func(t *testing.T) {
		rsRelayWaitReconnected(t, hostA, hostB, a1, b1)
		rsSetConfig(t, opA, "link.reconnect_grace", (60 * time.Second).String())
		rsSetConfig(t, opB, "link.reconnect_grace", (60 * time.Second).String())
		oldA := rsSetSendTimeout(t, opA, (20 * time.Second).String())
		oldB := rsSetSendTimeout(t, opB, (20 * time.Second).String())
		defer rsSetSendTimeout(t, opA, oldA)
		defer rsSetSendTimeout(t, opB, oldB)

		conn := rstDataConn(t, c, "hostB", relay.Address())
		hold := bProxy.AddRule(harness.DialRule{Targets: []string{relay.Address()}, Action: "hold"})
		defer bProxy.RemoveRule(hold)
		c.ResetConn(t, "hostB", conn)

		// Both hosts send during the cut: each call waits for the link and
		// delivers once after the path returns.
		fromB := srMark("relay-reconnecting-b-")
		fromA := srMark("relay-reconnecting-a-")
		chB := srSendAsync(t, b1, "a1@hostA.peer", fromB)
		chA := srSendAsync(t, a1, "b1@hostB.peer", fromA)
		time.Sleep(5 * time.Second)
		bProxy.RemoveRule(hold)

		resB := srAwait(t, chB, 20*time.Second, "the dialer's send across the restored relay")
		resB.MustOK(t)
		resA := srAwait(t, chA, 20*time.Second, "the acceptor's send across the restored relay")
		resA.MustOK(t)

		rsWaitDeliveredOnce(t, a1, fromB, "the dialer's message")
		rsWaitDeliveredOnce(t, b1, fromA, "the acceptor's message")
		rsRelayWaitReconnected(t, hostA, hostB, a1, b1)
	})

	t.Run("REQ-agent-messaging-103 relay stopped", func(t *testing.T) {
		rsRelayWaitReconnected(t, hostA, hostB, a1, b1)
		rsSetConfig(t, opA, "link.reconnect_grace", (60 * time.Second).String())
		rsSetConfig(t, opB, "link.reconnect_grace", (60 * time.Second).String())
		oldA := rsSetSendTimeout(t, opA, (5 * time.Second).String())
		oldB := rsSetSendTimeout(t, opB, (5 * time.Second).String())
		defer rsSetSendTimeout(t, opA, oldA)
		defer rsSetSendTimeout(t, opB, oldB)

		// Drop the relayed link at once and keep the redial from reaching the
		// relay, then stop the relay: the peer is reconnecting, not connected.
		link := rsBusyOpenDial(t, bProxy)
		hold := bProxy.AddRule(harness.DialRule{Targets: []string{link.Target}, Action: "hold"})
		defer bProxy.RemoveRule(hold)
		if n := bProxy.Reset(harness.DialMatch{ID: link.ID}); n == 0 {
			t.Fatalf("the relayed connection %s was not reset", link.ID)
		}
		relay.Stop(t, syscall.SIGTERM)
		// With the relay gone, refuse the direct path too, so the link stays
		// down for both sends rather than re-establishing over a direct dial.
		c.Cut(t, "hostA", "hostB")
		harness.Eventually(t, srWaitBound, "both sides see the relayed link down", func() (bool, string) {
			if srPeerConnected(t, hostA, "hostB.peer") || srPeerConnected(t, hostB, "hostA.peer") {
				return false, "a side still reports the link connected"
			}
			return true, ""
		})
		if srPeerConnected(t, hostA, "hostB.peer") || srPeerConnected(t, hostB, "hostA.peer") {
			t.Fatal("a side shows the peer connected with the relay stopped and the path cut")
		}

		// Each host sends while the relay is stopped: the same reconnecting
		// error, and neither message is delivered once the relay returns.
		fromB := srMark("relay-stopped-b-")
		res, elapsed := srSendWithin(t, b1, "a1@hostA.peer", fromB)
		res.MustCode(t, "peer_unreachable")
		if elapsed > 6*time.Second {
			t.Fatalf("the dialer's send returned after %s, want about the 5s budget", elapsed)
		}
		if !strings.HasPrefix(res.Text, "Not sent: the link to Broker hostA.peer is reconnecting") {
			t.Fatalf("the dialer's error is %q, want the reconnecting description", res.Text)
		}

		fromA := srMark("relay-stopped-a-")
		resA, elapsedA := srSendWithin(t, a1, "b1@hostB.peer", fromA)
		resA.MustCode(t, "peer_unreachable")
		if elapsedA > 6*time.Second {
			t.Fatalf("the acceptor's send returned after %s, want about the 5s budget", elapsedA)
		}
		if !strings.HasPrefix(resA.Text, "Not sent: the link to Broker hostB.peer is reconnecting") {
			t.Fatalf("the acceptor's error is %q, want the reconnecting description", resA.Text)
		}

		c.Restore(t)
		relay.Start(t)
		bProxy.RemoveRule(hold)
		rsRelayWaitReconnected(t, hostA, hostB, a1, b1)
		harness.Consistently(t, srQuietWindow, "neither message is delivered after the relay returns", func() (bool, string) {
			if srCountMark(a1.Fake().Frames(), fromB) != 0 || srCountMark(b1.Fake().Frames(), fromA) != 0 {
				return false, "a message reported Not sent was delivered"
			}
			return true, ""
		})
	})

	t.Run("REQ-agent-messaging-103 forwarder stops forwarding reports delivery unknown", func(t *testing.T) {
		rsRelayWaitReconnected(t, hostA, hostB, a1, b1)
		rsSetConfig(t, opA, "link.reconnect_grace", (60 * time.Second).String())
		rsSetConfig(t, opB, "link.reconnect_grace", (60 * time.Second).String())
		old := rsSetSendTimeout(t, opB, (5 * time.Second).String())
		defer rsSetSendTimeout(t, opB, old)

		// The request is written into the stalled connection and no reply comes
		// back, so the send must report delivery unknown, not not sent.
		link := rsBusyOpenDial(t, bProxy)
		stall := bProxy.Stall(harness.DialMatch{ID: link.ID})
		undo := func() { bProxy.Unstall(stall) }
		defer undo()

		res, elapsed := srSendWithin(t, b1, "a1@hostA.peer", srMark("forwarder-stalled-"))
		if elapsed > 6*time.Second {
			t.Fatalf("the send returned after %s, want about the 5s budget", elapsed)
		}
		res.MustCode(t, "delivery_unknown")

		undo()
		rsRelayWaitReconnected(t, hostA, hostB, a1, b1)
	})

	t.Run("REQ-agent-messaging-103 direct and relay both blocked reports peer unreachable", func(t *testing.T) {
		rsRelayWaitReconnected(t, hostA, hostB, a1, b1)
		rsSetConfig(t, opA, "link.reconnect_grace", (60 * time.Second).String())
		rsSetConfig(t, opB, "link.reconnect_grace", (60 * time.Second).String())
		old := rsSetSendTimeout(t, opB, (10 * time.Second).String())
		defer rsSetSendTimeout(t, opB, old)

		// Block every direct path between the hosts and refuse every dial to the
		// relay's host, then drop every connection B holds. No direct or relayed
		// link can be established, so the request is never written and the budget
		// ends with peer_unreachable rather than delivery_unknown.
		c.Cut(t, "hostA", "hostB")
		relayHost := relay.Address()
		if host, _, err := net.SplitHostPort(relayHost); err == nil {
			relayHost = host
		}
		refuse := bProxy.AddRule(harness.DialRule{Targets: []string{relayHost}, Action: "refuse"})
		defer bProxy.RemoveRule(refuse)
		c.ResetConnsTo(t, "hostB", "")
		harness.Eventually(t, srWaitBound, "the link goes down", func() (bool, string) {
			if srPeerConnected(t, hostB, "hostA.peer") {
				return false, "the link still reports connected"
			}
			return true, ""
		})

		res, elapsed := srSendWithin(t, b1, "a1@hostA.peer", srMark("direct-held-"))
		res.MustCode(t, "peer_unreachable")
		if elapsed > 11*time.Second {
			t.Fatalf("the send returned after %s, want at most 11s for a 10s budget", elapsed)
		}

		bProxy.RemoveRule(refuse)
		c.Restore(t)
		rsRelayWaitReconnected(t, hostA, hostB, a1, b1)
	})

	t.Run("REQ-agent-messaging-104 relay stops forwarding", func(t *testing.T) {
		rsRelayWaitReconnected(t, hostA, hostB, a1, b1)
		rsSetConfig(t, opA, "link.reconnect_grace", (60 * time.Second).String())
		rsSetConfig(t, opB, "link.reconnect_grace", (60 * time.Second).String())
		old := rsSetSendTimeout(t, opB, (10 * time.Second).String())
		defer rsSetSendTimeout(t, opB, old)

		// Hold the relayed link's established connection at the dial proxy. The
		// link still reports established because keepalive has not closed it, but
		// neither the request nor a reply crosses.
		link := rsBusyOpenDial(t, bProxy)
		stall := bProxy.Stall(harness.DialMatch{ID: link.ID})
		undo := func() { bProxy.Unstall(stall) }
		defer undo()

		res, elapsed := srSendWithin(t, b1, "a1@hostA.peer", srMark("relay-stops-forwarding-"))
		if elapsed > 11*time.Second {
			t.Fatalf("the send returned after %s, want at most 11s for a 10s budget", elapsed)
		}
		if !res.IsError {
			t.Fatalf("the send across a stalled forwarder succeeded: %s", res.Text)
		}
		if code := res.Code(); code != "delivery_unknown" && code != "peer_unreachable" {
			t.Fatalf("the error code is %q, want delivery_unknown or peer_unreachable; result: %s", code, res.Text)
		}

		undo()
		rsRelayWaitReconnected(t, hostA, hostB, a1, b1)
	})
}

// rsWaitDeliveredOnce waits until s holds exactly one frame carrying mark and
// checks that frame's body, then keeps watching for the quiet window so a
// duplicate delivered after the reply is still caught.
func rsWaitDeliveredOnce(t *testing.T, s *harness.Session, mark, what string) {
	t.Helper()
	harness.Eventually(t, srWaitBound, what, func() (bool, string) {
		switch n := srCountMark(s.Fake().Frames(), mark); {
		case n == 0:
			return false, "the message has not arrived"
		case n > 1:
			return false, fmt.Sprintf("the message arrived %d times", n)
		}
		return true, ""
	})
	harness.Consistently(t, srQuietWindow, what+" stays delivered exactly once", func() (bool, string) {
		if n := srCountMark(s.Fake().Frames(), mark); n != 1 {
			return false, fmt.Sprintf("the message appears %d times", n)
		}
		return true, ""
	})
	for _, frame := range s.Fake().Frames() {
		if strings.Contains(frame.Content, mark) {
			if body := srEnvelopeBody(t, frame.Content); body != mark {
				t.Fatalf("the delivered message has body %q, want %q", body, mark)
			}
		}
	}
}
