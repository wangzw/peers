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
	// rsGrace is the reconnect grace the reachability cases run with: short
	// enough that a peer becomes unreachable within a test, long enough that the
	// link's own redial does not restore it before a case checks the record.
	rsGrace = 5 * time.Second

	// rsGraceMargin is test-side polling and scheduler overhead on top of the
	// grace period, not a product allowance.
	rsGraceMargin = 2 * time.Second

	// rsHoldDialTimeout keeps a held first dial round open longer than the send
	// that reads the startup record.
	rsHoldDialTimeout = 60 * time.Second

	// rsRedialBackoff is the dialer's link.reconnect_min and link.reconnect_max
	// in the send-prompted redial case, both above 30 seconds so only a send's
	// own prompt can start an attempt inside the case's one-second windows.
	rsRedialBackoff = 31 * time.Second

	// rsDialerAttemptBound bounds the wait for the dialer's first background
	// attempt after a cut: the first wait of an interrupted dialer is an offset
	// drawn from below half of rsRedialBackoff.
	rsDialerAttemptBound = 20 * time.Second

	// rsPromptBound is one second plus measurement overhead, the window a send's
	// prompted redial has to start an attempt in.
	rsPromptBound = time.Second + srSendMargin
)

// rsConfig returns the start configuration of the reachability cluster: the fast
// timers with the short grace this file's cases run under.
func rsConfig() string {
	return harness.ConfigYAML(harness.FastTimers, fmt.Sprintf("link:\n  reconnect_grace: %s\n", rsGrace))
}

// rsSetConfig sets a configuration key on a session, failing the test on error.
func rsSetConfig(t *testing.T, s *harness.Session, key, value string) {
	t.Helper()
	s.Call(t, "set_config", map[string]any{"key": key, "value": value}).MustOK(t)
}

// rsSetSendTimeout sets send.request_timeout and returns the previous value.
func rsSetSendTimeout(t *testing.T, s *harness.Session, value string) string {
	t.Helper()
	return srSetSendTimeout(t, s, value)
}

// rsWaitReconnected waits until both sides report the link connected and each
// session lists the other again.
func rsWaitReconnected(t *testing.T, aNode, bNode *harness.Node, a1, b1 *harness.Session) {
	t.Helper()
	srWaitConnected(t, aNode, "hostB.peer", srRelinkBound)
	srWaitConnected(t, bNode, "hostA.peer", srRelinkBound)
	srWaitRoster(t, a1, "a1", b1, "b1")
}

// rsWaitGrace waits out one reconnect grace from downAt, when the Broker holds
// the peer unreachable. list_brokers reports only whether the link is connected,
// so the state is not observable directly and the wait is the grace plus a fixed
// margin.
func rsWaitGrace(t *testing.T, grace time.Duration, downAt time.Time) {
	t.Helper()
	harness.Eventually(t, grace+rsGraceMargin+harness.EventTimeout, "the grace period passes", func() (bool, string) {
		return time.Since(downAt) >= grace+rsGraceMargin, "the grace period has not passed yet"
	})
}

// rsWaitUnreachable waits out rsGrace from downAt.
func rsWaitUnreachable(t *testing.T, downAt time.Time) {
	t.Helper()
	rsWaitGrace(t, rsGrace, downAt)
}

// rsAgentUniqueAddress returns the unique address of the agent named name as
// the listing session sees it.
func rsAgentUniqueAddress(t *testing.T, lister *harness.Session, name string) string {
	t.Helper()
	unique := ""
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "list_agents shows "+name+"'s unique address", func(deadline time.Time) (bool, string) {
		out, state := srListAgentsPoll(t, deadline, lister)
		if state != "" {
			return false, state
		}
		agent, ok := srFindAgent(out, name)
		if !ok {
			return false, name + " is not listed"
		}
		if agent.UniqueAddress == "" {
			return false, name + "'s unique address is empty"
		}
		unique = agent.UniqueAddress
		return true, ""
	})
	return unique
}

// rsResetDialerBackoff restores the dialer's backoff to the FastTimers values,
// setting reconnect_min first so the cross-key check sees max >= min.
func rsResetDialerBackoff(t *testing.T, op *harness.Session) {
	t.Helper()
	rsSetConfig(t, op, "link.reconnect_min", "100ms")
	rsSetConfig(t, op, "link.reconnect_max", harness.FastReconnectMax.String())
}

// TestReachabilitySends covers the sends and lists that follow each peer's
// reachability: a reconnecting peer's agents stay addressable within the send
// budget, a budget that runs out before the request was written reports
// peer_unreachable, the budget is a hard cap, the unreachable error names the
// time and the reason, a refused link is unreachable at once, a failed send
// prompts a redial, a send waits for the peer's first roster, and membership
// changes made while reconnecting take effect after the link returns.
func TestReachabilitySends(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoNAT)
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	srStartBroker(t, aNode, rsConfig())
	srStartBroker(t, bNode, rsConfig())
	opA, opB := srOperator(t, aNode), srOperator(t, bNode)

	a1 := srSession(t, aNode, "a1")
	b1 := srSession(t, bNode, "b1")
	defer a1.End(t)
	defer b1.End(t)

	key := srCreateKey(t, opA)
	aAddr := srShownAddress(t, c, "hostA", key.Addresses)
	srConnect(t, opB, aAddr, key.Key).MustOK(t)
	srWaitConnected(t, bNode, "hostA.peer", srRelinkBound)
	srWaitConnected(t, aNode, "hostB.peer", srRelinkBound)
	srWaitRoster(t, a1, "a1", b1, "b1")

	// B dials A, so B is the dialer and A the acceptor.

	t.Run("REQ-broker-pairing-064 a failed send prompts a redial", func(t *testing.T) {
		rsWaitReconnected(t, aNode, bNode, a1, b1)
		rsSetConfig(t, opA, "link.reconnect_grace", rsGrace.String())
		rsSetConfig(t, opB, "link.reconnect_grace", rsGrace.String())
		// Raise the dialer's backoff above 30 seconds so only the send's own
		// prompt can start an attempt inside the case's one-second windows. Set
		// reconnect_max first so the cross-key check sees max >= min at each step.
		rsSetConfig(t, opB, "link.reconnect_max", rsRedialBackoff.String())
		rsSetConfig(t, opB, "link.reconnect_min", rsRedialBackoff.String())
		defer rsResetDialerBackoff(t, opB)

		// A failed send on an unreachable record prompts the dialer to redial at
		// once, and the restored path lets that attempt reach the acceptor.
		cnt := c.DialCounter(t, "hostB", "")
		srCutAndWaitDown(t, c, aNode, bNode)
		downAt := time.Now()
		// Wait out the dialer's first background attempt so its next scheduled
		// one is a full backoff (above 30s) away and cannot satisfy the check
		// after the send.
		harness.Eventually(t, rsDialerAttemptBound, "the dialer's first background redial attempt", func() (bool, string) {
			if cnt() > 0 {
				return true, ""
			}
			return false, "the dialer has made no attempt yet"
		})
		rsWaitUnreachable(t, downAt)

		c.Restore(t)
		before := cnt()
		res, elapsed := srSendWithin(t, b1, "a1@hostA.peer", srMark("prompt-redial-"))
		res.MustCode(t, "peer_unreachable")
		if elapsed > 2*time.Second {
			t.Fatalf("the send returned after %s, want at once on an unreachable record", elapsed)
		}
		harness.Eventually(t, rsPromptBound, "the send prompts a redial within a second", func() (bool, string) {
			if cnt() > before {
				return true, ""
			}
			return false, "no dial attempt within the window after the send"
		})

		srWaitConnected(t, bNode, "hostA.peer", srRelinkBound)
		later := srMark("prompt-redial-later-")
		res, _ = srSendWithin(t, b1, "a1@hostA.peer", later)
		res.MustOK(t)
		harness.Eventually(t, srWaitBound, "the later send reaches the target once", func() (bool, string) {
			if got := srCountMark(a1.Fake().Frames(), later); got != 1 {
				return false, fmt.Sprintf("the target received the message %d times, want exactly once", got)
			}
			return true, ""
		})

		// Ten failed sends within one second start at most one attempt beyond
		// those the dialer's own waits schedule.
		cnt = c.DialCounter(t, "hostB", "")
		srCutAndWaitDown(t, c, aNode, bNode)
		downAt = time.Now()
		harness.Eventually(t, rsDialerAttemptBound, "the dialer's next background redial attempt", func() (bool, string) {
			if cnt() > 0 {
				return true, ""
			}
			return false, "the dialer has made no attempt yet"
		})
		rsWaitUnreachable(t, downAt)

		controlBefore := cnt()
		time.Sleep(time.Second)
		baseline := cnt() - controlBefore

		windowStart := time.Now()
		sendsBefore := cnt()
		for i := 0; i < 10; i++ {
			r, took := srSendWithin(t, b1, "a1@hostA.peer", srMark("prompt-redial-rate-"))
			r.MustCode(t, "peer_unreachable")
			if took > 2*time.Second {
				t.Fatalf("failed send %d returned after %s, want at once on an unreachable record", i+1, took)
			}
		}
		if left := time.Until(windowStart.Add(time.Second)); left > 0 {
			time.Sleep(left)
		}
		extra := cnt() - sendsBefore
		if extra > baseline+1 {
			t.Fatalf("ten failed sends within one second started %d dial attempts, want at most one beyond the background's %d", extra, baseline)
		}

		// Restore the fast backoff and the path; a failed send then prompts the
		// redial that brings the link back.
		rsResetDialerBackoff(t, opB)
		c.Restore(t)
		res, _ = srSendWithin(t, b1, "a1@hostA.peer", srMark("prompt-redial-recover-"))
		res.MustCode(t, "peer_unreachable")
		rsWaitReconnected(t, aNode, bNode, a1, b1)
	})

	t.Run("REQ-topics-035 changes while reconnecting", func(t *testing.T) {
		rsWaitReconnected(t, aNode, bNode, a1, b1)
		rsSetConfig(t, opA, "link.reconnect_grace", (60 * time.Second).String())
		rsSetConfig(t, opB, "link.reconnect_grace", (60 * time.Second).String())

		srCutAndWaitDown(t, c, aNode, bNode)
		b1.Call(t, "leave_topic", map[string]any{"name": srTopic}).MustOK(t)
		b2 := srSession(t, bNode, "b2")
		defer b2.End(t)

		c.Restore(t)
		srWaitConnected(t, aNode, "hostB.peer", srRelinkBound)
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "a1 sees b2 and no longer b1 after the link returns", func(deadline time.Time) (bool, string) {
			out, state := srListAgentsPoll(t, deadline, a1)
			if state != "" {
				return false, state
			}
			if _, ok := srFindAgent(out, "b2"); !ok {
				return false, "b2 is not listed"
			}
			if _, ok := srFindAgent(out, "b1"); ok {
				return false, "b1 is still listed after leaving the topic"
			}
			return true, ""
		})
		b1.Call(t, "join_topic", map[string]any{"name": srTopic}).MustOK(t)
	})

	t.Run("REQ-agent-messaging-102 reconnecting peer stays addressable", func(t *testing.T) {
		rsWaitReconnected(t, aNode, bNode, a1, b1)
		rsSetConfig(t, opA, "link.reconnect_grace", (60 * time.Second).String())
		rsSetConfig(t, opB, "link.reconnect_grace", (60 * time.Second).String())
		oldA := rsSetSendTimeout(t, opA, (20 * time.Second).String())
		oldB := rsSetSendTimeout(t, opB, (20 * time.Second).String())
		defer rsSetSendTimeout(t, opA, oldA)
		defer rsSetSendTimeout(t, opB, oldB)

		a1Unique := rsAgentUniqueAddress(t, b1, "a1")
		b1Unique := rsAgentUniqueAddress(t, a1, "b1")

		cases := []struct {
			what   string
			from   *harness.Session
			to     string
			target *harness.Session
		}{
			{"dialer to acceptor by display address", b1, "a1@hostA.peer", a1},
			{"acceptor to dialer by display address", a1, "b1@hostB.peer", b1},
			{"dialer to acceptor by unique address", b1, a1Unique, a1},
			{"acceptor to dialer by unique address", a1, b1Unique, b1},
		}
		for i, tc := range cases {
			mark := srMark("reconnecting-delivered-")
			srCutAndWaitDown(t, c, aNode, bNode)
			ch := srSendAsync(t, tc.from, tc.to, mark)
			// REQ-agent-messaging-102 restores the path five seconds later, so
			// the send is issued while the link is down and must survive that
			// long before the restore.
			time.Sleep(5 * time.Second)
			c.Restore(t)
			res := srAwait(t, ch, 20*time.Second, "the send across the restored link, "+tc.what)
			res.MustOK(t)
			rsWaitDeliveredOnce(t, tc.target, mark, "the target receives the message, "+tc.what)
			if i+1 < len(cases) {
				rsWaitReconnected(t, aNode, bNode, a1, b1)
				continue
			}
			srWaitConnected(t, bNode, "hostA.peer", srRelinkBound)
			srWaitConnected(t, aNode, "hostB.peer", srRelinkBound)
			srWaitRoster(t, a1, "a1", b1, "b1")
		}
	})

	t.Run("REQ-agent-messaging-103 budget ran out before the request was written", func(t *testing.T) {
		rsWaitReconnected(t, aNode, bNode, a1, b1)
		rsSetConfig(t, opA, "link.reconnect_grace", (60 * time.Second).String())
		rsSetConfig(t, opB, "link.reconnect_grace", (60 * time.Second).String())
		oldA := rsSetSendTimeout(t, opA, (5 * time.Second).String())
		oldB := rsSetSendTimeout(t, opB, (5 * time.Second).String())
		defer rsSetSendTimeout(t, opA, oldA)
		defer rsSetSendTimeout(t, opB, oldB)

		srCutAndWaitDown(t, c, aNode, bNode)

		fromB := srMark("not-written-b-")
		resB, elapsedB := srSendWithin(t, b1, "a1@hostA.peer", fromB)
		rsRequireReconnectingError(t, resB, "hostA.peer", elapsedB)
		fromA := srMark("not-written-a-")
		resA, elapsedA := srSendWithin(t, a1, "b1@hostB.peer", fromA)
		rsRequireReconnectingError(t, resA, "hostB.peer", elapsedA)

		c.Restore(t)
		srWaitConnected(t, bNode, "hostA.peer", srRelinkBound)
		srWaitRoster(t, a1, "a1", b1, "b1")
		harness.Consistently(t, srQuietWindow, "neither not-written message arrives", func() (bool, string) {
			if srCountMark(a1.Fake().Frames(), fromA) != 0 || srCountMark(b1.Fake().Frames(), fromB) != 0 {
				return false, "a message reported Not sent was delivered"
			}
			return true, ""
		})
	})

	t.Run("REQ-agent-messaging-104 the budget is a hard cap", func(t *testing.T) {
		rsWaitReconnected(t, aNode, bNode, a1, b1)
		rsSetConfig(t, opA, "link.reconnect_grace", (60 * time.Second).String())
		rsSetConfig(t, opB, "link.reconnect_grace", (60 * time.Second).String())
		old := rsSetSendTimeout(t, opB, (10 * time.Second).String())
		defer rsSetSendTimeout(t, opB, old)

		// Stop the target's Broker with the path still up, so the peer is
		// reconnecting from B's view while the target is gone. A 10s budget sends
		// into that state: the call is capped at its budget, not the grace.
		if code := aNode.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping the target's Broker exited %d", code)
		}
		harness.Eventually(t, srWaitBound, "the dialer's Broker sees the target down", func() (bool, string) {
			if srPeerConnected(t, bNode, "hostA.peer") {
				return false, "the link still reports connected"
			}
			return true, ""
		})
		res, elapsed := srSendWithin(t, b1, "a1@hostA.peer", srMark("hard-cap-10s-"))
		res.MustCode(t, "peer_unreachable")
		if elapsed > 11*time.Second {
			t.Fatalf("the send returned after %s, want at most 11s for a 10s budget", elapsed)
		}

		// A 45s budget ends inside the grace, so the Broker's own reconnecting
		// error reaches the caller before the tool's 30s limit. Still no cut, so
		// the stopped Broker is the only fault.
		rsSetSendTimeout(t, opB, (45 * time.Second).String())
		start := time.Now()
		r, err := b1.CallErrWithin(40*time.Second, "send_message", map[string]any{"to": "a1@hostA.peer", "message": srMark("hard-cap-45s-")})
		if err != nil {
			t.Fatalf("send_message with a 45s budget: %v", err)
		}
		elapsed = time.Since(start)
		r.MustCode(t, "peer_unreachable")
		const reconnecting = "Not sent: the link to Broker hostA.peer is reconnecting"
		if !strings.HasPrefix(r.Text, reconnecting) {
			t.Fatalf("the 45s send returned %q, want it to start %q", r.Text, reconnecting)
		}
		if elapsed > 30*time.Second {
			t.Fatalf("send_message returned after %s, want within the tool's 30s limit", elapsed)
		}

		// Restart the target's Broker, and re-register the target agent and the
		// operator.
		srStartBroker(t, aNode, rsConfig())
		a1.StopMCP(t, syscall.SIGTERM)
		a1.RestartMCP(t)
		opA.StopMCP(t, syscall.SIGTERM)
		opA.RestartMCP(t)
		srWaitRegistered(t, a1, "a1")
		srJoin(t, a1, srTopic)
		harness.WaitConnected(t, opA, srWaitBound)
		srWaitConnected(t, bNode, "hostA.peer", srRelinkBound)
		srWaitRoster(t, a1, "a1", b1, "b1")
	})

	t.Run("REQ-agent-messaging-105 the unreachable error", func(t *testing.T) {
		rsWaitReconnected(t, aNode, bNode, a1, b1)
		rsSetConfig(t, opA, "link.reconnect_grace", rsGrace.String())
		rsSetConfig(t, opB, "link.reconnect_grace", rsGrace.String())

		srCutAndWaitDown(t, c, aNode, bNode)
		downAt := time.Now()
		rsWaitUnreachable(t, downAt)

		res, elapsed := srSendWithin(t, b1, "a1@hostA.peer", srMark("unreachable-error-"))
		res.MustCode(t, "peer_unreachable")
		if elapsed > 2*time.Second {
			t.Fatalf("the send returned after %s, want at once on an unreachable record", elapsed)
		}
		const prefix = "Not sent: Broker hostA.peer has been unreachable since "
		if !strings.HasPrefix(res.Text, prefix) {
			t.Fatalf("the error is %q, want it to start %q", res.Text, prefix)
		}
		stamp := strings.TrimPrefix(res.Text, prefix)
		if at := strings.IndexByte(stamp, ';'); at >= 0 {
			stamp = stamp[:at]
		}
		since, err := time.Parse(time.RFC3339, strings.TrimSpace(stamp))
		if err != nil {
			t.Fatalf("the error %q carries no RFC3339 time after %q: %v", res.Text, prefix, err)
		}
		if since.Before(downAt.Truncate(time.Second)) {
			t.Fatalf("the error reports the Broker unreachable since %s, earlier than the cut at %s", since.UTC(), downAt.UTC())
		}
		if !strings.Contains(res.Text, "none of its addresses could be reached") {
			t.Fatalf("the error %q does not state that none of its addresses could be reached", res.Text)
		}

		// The acceptor sends too, over its own record: the same prefix and a time
		// no earlier than the cut, but the acceptor's own reason, that the
		// connection was lost and it is waiting for the dialer to connect again.
		resA, elapsedA := srSendWithin(t, a1, "b1@hostB.peer", srMark("unreachable-error-a-"))
		resA.MustCode(t, "peer_unreachable")
		if elapsedA > 2*time.Second {
			t.Fatalf("the acceptor's send returned after %s, want at once on an unreachable record", elapsedA)
		}
		const acceptorPrefix = "Not sent: Broker hostB.peer has been unreachable since "
		if !strings.HasPrefix(resA.Text, acceptorPrefix) {
			t.Fatalf("the acceptor's error is %q, want it to start %q", resA.Text, acceptorPrefix)
		}
		astamp := strings.TrimPrefix(resA.Text, acceptorPrefix)
		if at := strings.IndexByte(astamp, ';'); at >= 0 {
			astamp = astamp[:at]
		}
		asince, err := time.Parse(time.RFC3339, strings.TrimSpace(astamp))
		if err != nil {
			t.Fatalf("the acceptor's error %q carries no RFC3339 time after %q: %v", resA.Text, acceptorPrefix, err)
		}
		if asince.Before(downAt.Truncate(time.Second)) {
			t.Fatalf("the acceptor's error reports the Broker unreachable since %s, earlier than the cut at %s", asince.UTC(), downAt.UTC())
		}
		// REQ-agent-messaging-105 requires the error to state the latest reason.
		// The acceptor's own record carries its teardown: the connection was lost,
		// and it is waiting for the dialer to connect again.
		if !strings.Contains(resA.Text, "the connection was lost") {
			t.Fatalf("the acceptor's error %q does not state that the connection was lost", resA.Text)
		}
		if !strings.Contains(resA.Text, "waiting for it to connect") {
			t.Fatalf("the acceptor's error %q does not state that this Broker is waiting for it to connect", resA.Text)
		}

		// Restore the path and hold the dialer's attempts to the peer, so the
		// first dial round stays open and the record keeps the startup reason.
		c.Restore(t)
		bProxy := c.DialProxy(t, "hostB")
		peerDial := rsBusyDial(t, bProxy)
		hold := bProxy.AddRule(harness.DialRule{Targets: []string{peerDial.Target}, Action: "hold"})
		if code := bNode.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping the dialer's Broker exited %d", code)
		}
		srStartBroker(t, bNode, harness.ConfigYAML(harness.FastTimers, fmt.Sprintf("link:\n  reconnect_grace: %s\n  dial_timeout: %s\n", rsGrace, rsHoldDialTimeout)))
		b1.StopMCP(t, syscall.SIGTERM)
		b1.RestartMCP(t)
		srWaitRegistered(t, b1, "b1")
		srJoin(t, b1, srTopic)
		res, elapsed = srSendWithin(t, b1, "a1@hostA.peer", srMark("unreachable-startup-"))
		res.MustCode(t, "peer_unreachable")
		if elapsed > 2*time.Second {
			t.Fatalf("the send returned after %s, want at once after the restart", elapsed)
		}
		if !strings.Contains(res.Text, "no link has been established since this Broker started") {
			t.Fatalf("the error %q does not state the startup reason", res.Text)
		}
		bProxy.RemoveRule(hold)
		srWaitConnected(t, bNode, "hostA.peer", srRelinkBound)
		srWaitRoster(t, a1, "a1", b1, "b1")
	})

	t.Run("REQ-agent-messaging-107 send waits for the first roster", func(t *testing.T) {
		rsWaitReconnected(t, aNode, bNode, a1, b1)
		rsSetConfig(t, opA, "link.reconnect_grace", rsGrace.String())
		rsSetConfig(t, opB, "link.reconnect_grace", rsGrace.String())

		if code := bNode.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping the target's Broker exited %d", code)
		}
		downAt := time.Now()
		rsWaitUnreachable(t, downAt)

		// Keep B from reaching A until b1 is registered and joined, so A first
		// shows the peer connected only after B's roster already holds b1. The
		// sends below then begin while that roster is still on its way to A.
		c.Cut(t, "hostA", "hostB")
		srStartBroker(t, bNode, rsConfig())
		b1.StopMCP(t, syscall.SIGTERM)
		b1.RestartMCP(t)
		srWaitRegistered(t, b1, "b1")
		srJoin(t, b1, srTopic)
		if srPeerConnected(t, aNode, "hostB.peer") {
			c.Restore(t)
			t.Fatal("A showed the peer connected while the path to it was cut")
		}
		c.Restore(t)
		srWaitConnected(t, aNode, "hostB.peer", srRelinkBound)

		// From the moment the sender's Broker shows the peer connected, send
		// repeatedly: none may return not_found or not_visible while the peer's
		// first roster has not arrived.
		var delivered []string
		deadline := time.Now().Add(harness.EventTimeout)
		for time.Now().Before(deadline) && len(delivered) < 3 {
			mark := srMark("first-roster-")
			r := a1.Call(t, "send_message", map[string]any{"to": "b1@hostB.peer", "message": mark})
			if !r.IsError {
				delivered = append(delivered, mark)
				continue
			}
			if strings.Contains(r.Text, "not_found") || strings.Contains(r.Text, "not_visible") {
				t.Fatalf("a send from the connected moment returned %q, want no not_found or not_visible", r.Text)
			}
			time.Sleep(200 * time.Millisecond)
		}
		if len(delivered) == 0 {
			t.Fatal("no send across the restored link was delivered")
		}
		harness.Eventually(t, srWaitBound, "every delivered message reaches the target", func() (bool, string) {
			for _, mark := range delivered {
				if srCountMark(b1.Fake().Frames(), mark) < 1 {
					return false, "a message reported delivered has not reached the target"
				}
			}
			return true, ""
		})
		for _, mark := range delivered {
			if got := srCountMark(b1.Fake().Frames(), mark); got != 1 {
				t.Fatalf("the target session received delivered message %q %d times, want exactly once", mark, got)
			}
		}
	})

	t.Run("REQ-broker-pairing-062 a refused link is unreachable at once", func(t *testing.T) {
		rsWaitReconnected(t, aNode, bNode, a1, b1)
		// A, the acceptor, unpairs B, the dialer; B keeps dialing and A rejects
		// it as not a peer, so B's record becomes a refusal.
		opA.Call(t, "disconnect_broker", map[string]any{"broker": "hostB.peer"}).MustOK(t)

		harness.Eventually(t, srWaitBound, "a send to the refused peer fails at once", func() (bool, string) {
			r, err := b1.CallErrWithin(3*time.Second, "send_message", map[string]any{"to": "a1@hostA.peer", "message": srMark("refused-")}) // eventually-call-allow: the refused send is the observation itself, not a polled read
			if err != nil {
				return false, err.Error()
			}
			if !r.IsError {
				return false, "the send succeeded"
			}
			if !strings.Contains(r.Text, "no longer recognizes this Broker as its peer") || !strings.Contains(r.Text, "peer_unreachable") {
				return false, r.Text
			}
			return true, ""
		})
	})
}

// rsBusyDial returns the dial the proxy carried the most bytes on, which is the
// peer link rather than a held or refused attempt. It includes closed dials, so
// a caller can read the target a peer link used before the link went down.
func rsBusyDial(t *testing.T, p *harness.DialProxy) harness.DialConn {
	t.Helper()
	var best harness.DialConn
	for _, c := range p.Conns("", true) {
		if c.BytesUp+c.BytesDown > best.BytesUp+best.BytesDown {
			best = c
		}
	}
	if best.ID == "" {
		t.Fatal("the dial proxy carried no peer-link dial")
	}
	return best
}

// rsBusyOpenDial returns the open dial the proxy carries the most bytes on.
func rsBusyOpenDial(t *testing.T, p *harness.DialProxy) harness.DialConn {
	t.Helper()
	var best harness.DialConn
	for _, c := range p.Conns("", false) {
		if c.State != "open" {
			continue
		}
		if c.BytesUp+c.BytesDown > best.BytesUp+best.BytesDown {
			best = c
		}
	}
	if best.ID == "" {
		t.Fatal("the dial proxy carried no open peer-link dial")
	}
	return best
}

// rsRequireReconnectingError checks a send's result and timing for a budget that
// ended before the request was written.
func rsRequireReconnectingError(t *testing.T, res harness.Result, alias string, elapsed time.Duration) {
	t.Helper()
	res.MustCode(t, "peer_unreachable")
	want := "Not sent: the link to Broker " + alias + " is reconnecting"
	if !strings.HasPrefix(res.Text, want) {
		t.Fatalf("the error is %q, want it to start %q", res.Text, want)
	}
	if elapsed > 6*time.Second {
		t.Fatalf("the send returned after %s, want about the 5s budget", elapsed)
	}
}
