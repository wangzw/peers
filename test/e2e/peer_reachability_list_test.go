//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// prGrace is the reconnect grace the state transitions run under: long
	// enough to observe reconnecting before the record becomes unreachable.
	prGrace = 10 * time.Second

	// prRefusedGrace is the grace the immediate-refusal case runs under; the
	// refusal must not wait for it.
	prRefusedGrace = 60 * time.Second

	// prRefusalBound is how long after the unpairing the record may carry the
	// refusal's time, covering a dial round and its handshake. It is the
	// assertion's tolerance, not a wait bound: a list_brokers call may take up
	// to its own wait bound.
	prRefusalBound = 4 * time.Second

	// prStartupReason is the reason a restarted Broker records for a peer it has
	// not linked with yet.
	prStartupReason = "no link has been established since this Broker started"

	// prNotAPeerReason is the status detail of a peer that unpaired this Broker.
	prNotAPeerReason = "the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect"
)

func prFindBroker(out mcpserver.ListBrokersOut, alias string) (mcpserver.BrokerOut, bool) {
	for _, broker := range out.Brokers {
		if broker.Alias == alias {
			return broker, true
		}
	}
	return mcpserver.BrokerOut{}, false
}

// prWaitListings waits until list_brokers and peers broker list both show alias
// in one of states, and returns the list_brokers entry. For a state other than
// connected, reachability_since must be present and, when notBefore is not
// zero, no earlier than it; status_detail must be present and, when
// detailPrefix is set, start with it.
func prWaitListings(t *testing.T, bound time.Duration, session *harness.Session, host *harness.Node, alias string, states []string, notBefore time.Time, detailPrefix string) mcpserver.BrokerOut {
	t.Helper()
	var entry mcpserver.BrokerOut
	harness.EventuallyPoll(t, bound, "both listings show "+alias+" as "+strings.Join(states, " or "), func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, session, deadline)
		if err != nil {
			return false, err.Error()
		}
		broker, ok := prFindBroker(out, alias)
		if !ok {
			return false, alias + " is not listed"
		}
		if msg := prCheckEntry(broker, states, notBefore, detailPrefix); msg != "" {
			return false, msg
		}
		if msg := prTerminalMatches(t, host, alias, broker); msg != "" {
			return false, msg
		}
		entry = broker
		return true, ""
	})
	return entry
}

// prCheckEntry validates one list_brokers entry against the expected states.
func prCheckEntry(broker mcpserver.BrokerOut, states []string, notBefore time.Time, detailPrefix string) string {
	matched := false
	for _, state := range states {
		if broker.Reachability == state {
			matched = true
		}
	}
	if !matched {
		return fmt.Sprintf("reachability is %q, want %v", broker.Reachability, states)
	}
	if broker.Reachability == "connected" {
		if broker.ReachabilitySince != "" {
			return "reachability_since is set for a connected peer"
		}
		return ""
	}
	if broker.ReachabilitySince == "" {
		return "reachability_since is empty for a peer that is not connected"
	}
	since, err := time.Parse(time.RFC3339, broker.ReachabilitySince)
	if err != nil {
		return "reachability_since is not RFC 3339: " + broker.ReachabilitySince
	}
	if !notBefore.IsZero() && since.Before(notBefore.Truncate(time.Second).Add(-time.Second)) {
		return fmt.Sprintf("reachability_since %s is earlier than %s", broker.ReachabilitySince, notBefore)
	}
	if broker.StatusDetail == "" {
		return "status_detail is empty for a peer that is not connected"
	}
	if detailPrefix != "" && !strings.HasPrefix(broker.StatusDetail, detailPrefix) {
		return fmt.Sprintf("status_detail %q does not start with %q", broker.StatusDetail, detailPrefix)
	}
	return ""
}

// prTerminalMatches runs peers broker list and compares alias's REACHABILITY and
// SINCE cells with the list_brokers entry.
func prTerminalMatches(t *testing.T, host *harness.Node, alias string, broker mcpserver.BrokerOut) string {
	t.Helper()
	res := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "list"}, nil)
	if res.ExitCode != 0 {
		return fmt.Sprintf("peers broker list exited %d: %s", res.ExitCode, res.Stderr)
	}
	header, rows, ok := sdSplitTable(res.Stdout)
	if !ok {
		return "the output is not a table"
	}
	reachAt := sdColumnIndex(header, "REACHABILITY")
	sinceAt := sdColumnIndex(header, "SINCE")
	if reachAt < 0 || sinceAt < 0 {
		return fmt.Sprintf("the table has no REACHABILITY or SINCE column: %v", header)
	}
	row := sdRowByAlias(header, rows, alias)
	if row == nil {
		return "no row for " + alias
	}
	wantReach := broker.Reachability
	if wantReach == "" {
		wantReach = "-"
	}
	wantSince := broker.ReachabilitySince
	if wantSince == "" {
		wantSince = "-"
	}
	if row[reachAt] != wantReach {
		return fmt.Sprintf("REACHABILITY is %q, list_brokers says %q", row[reachAt], wantReach)
	}
	if row[sinceAt] != wantSince {
		return fmt.Sprintf("SINCE is %q, list_brokers says %q", row[sinceAt], wantSince)
	}
	return ""
}

// prSendReason sends to target and returns the reason a peer_unreachable error
// states after "latest reason: ".
func prSendReason(t *testing.T, from *harness.Session, target string) string {
	t.Helper()
	res, _ := srSendWithin(t, from, target, srMark("reachability-list-"))
	res.MustCode(t, "peer_unreachable")
	const marker = "latest reason: "
	at := strings.Index(res.Text, marker)
	if at < 0 {
		t.Fatalf("the send error %q carries no %q", res.Text, marker)
	}
	reason := res.Text[at+len(marker):]
	if end := strings.IndexByte(reason, ';'); end >= 0 {
		reason = reason[:end]
	}
	return reason
}

// prFirstDetailText returns the first of the texts a status detail joins with
// "; ". It equals the whole reason only when the reason contains no "; " of its
// own, which holds for the cut and restart reasons this file compares it with;
// the not-a-peer reason contains one, so the refusal case compares the whole
// detail.
func prFirstDetailText(detail string) string {
	if at := strings.Index(detail, "; "); at >= 0 {
		return detail[:at]
	}
	return detail
}

// TestPeerReachabilityListed reads each peer's reachability from list_brokers
// and peers broker list on both sides as a link goes down, the grace passes,
// the dialer restarts and the peer refuses the link, and checks that the status
// detail states the reason and that the two listings agree.
func TestPeerReachabilityListed(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoNAT)
	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	srStartBroker(t, aNode, rsConfig())
	srStartBroker(t, bNode, rsConfig())
	opA, opB := srOperator(t, aNode), srOperator(t, bNode)
	defer opA.End(t)
	defer opB.End(t)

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

	t.Run("REQ-broker-pairing-062 connected", func(t *testing.T) {
		prWaitListings(t, harness.EventTimeout, opA, aNode, "hostB.peer", []string{"connected"}, time.Time{}, "")
		prWaitListings(t, harness.EventTimeout, opB, bNode, "hostA.peer", []string{"connected"}, time.Time{}, "")
	})

	rsSetConfig(t, opA, "link.reconnect_grace", prGrace.String())
	rsSetConfig(t, opB, "link.reconnect_grace", prGrace.String())

	cutAt := time.Now()
	srCutAndWaitDown(t, c, aNode, bNode)

	t.Run("REQ-broker-pairing-062 reconnecting", func(t *testing.T) {
		prWaitListings(t, harness.EventTimeout, opA, aNode, "hostB.peer", []string{"reconnecting"}, cutAt, "")
		prWaitListings(t, harness.EventTimeout, opB, bNode, "hostA.peer", []string{"reconnecting"}, cutAt, "")
	})

	t.Run("REQ-broker-pairing-062 unreachable", func(t *testing.T) {
		prWaitListings(t, harness.EventTimeout, opA, aNode, "hostB.peer", []string{"unreachable"}, cutAt.Add(prGrace), "")
		dialer := prWaitListings(t, harness.EventTimeout, opB, bNode, "hostA.peer", []string{"unreachable"}, cutAt.Add(prGrace), "")
		// REQ-broker-discovery-036: the send states the reason the detail starts
		// with, in the same words.
		reason := prSendReason(t, b1, "a1@hostA.peer")
		if got := prFirstDetailText(dialer.StatusDetail); got != reason {
			t.Fatalf("status_detail %q starts with %q, want the send error's reason %q", dialer.StatusDetail, got, reason)
		}
	})

	t.Run("REQ-broker-pairing-062 after the dialer restarts", func(t *testing.T) {
		// Hold the peer dial: a refused attempt reports a failure at once and
		// would replace the startup reason before it could be read.
		bProxy := c.DialProxy(t, "hostB")
		peerDial := rsBusyDial(t, bProxy)
		hold := bProxy.AddRule(harness.DialRule{Targets: []string{peerDial.Target}, Action: "hold"})
		if code := bNode.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping the dialer's Broker exited %d", code)
		}
		restartAt := time.Now()
		srStartBroker(t, bNode, harness.ConfigYAML(harness.FastTimers, fmt.Sprintf("link:\n  reconnect_grace: %s\n  dial_timeout: %s\n", prGrace, rsHoldDialTimeout)))
		b1.StopMCP(t, syscall.SIGTERM)
		b1.RestartMCP(t)
		opB.StopMCP(t, syscall.SIGTERM)
		opB.RestartMCP(t)
		srWaitRegistered(t, b1, "b1")
		srJoin(t, b1, srTopic)
		harness.WaitConnected(t, opB, srWaitBound)

		startup := prWaitListings(t, harness.EventTimeout, opB, bNode, "hostA.peer", []string{"unreachable"}, restartAt, prStartupReason)
		if reason := prSendReason(t, b1, "a1@hostA.peer"); prFirstDetailText(startup.StatusDetail) != reason {
			t.Fatalf("status_detail %q starts with %q, want the send error's reason %q", startup.StatusDetail, prFirstDetailText(startup.StatusDetail), reason)
		}

		// Restore before releasing the held dial, so it opens instead of being
		// refused by the cut's rule. No user action re-establishes the link.
		c.Restore(t)
		bProxy.RemoveRule(hold)
		rsWaitReconnected(t, aNode, bNode, a1, b1)
		// REQ-broker-pairing-062, -035 and -037: the restore brings both
		// listings back to connected with no SINCE.
		prWaitListings(t, harness.EventTimeout, opA, aNode, "hostB.peer", []string{"connected"}, time.Time{}, "")
		prWaitListings(t, harness.EventTimeout, opB, bNode, "hostA.peer", []string{"connected"}, time.Time{}, "")
	})

	t.Run("REQ-broker-pairing-062 a refused link is unreachable at once", func(t *testing.T) {
		rsSetConfig(t, opA, "link.reconnect_grace", prRefusedGrace.String())
		rsSetConfig(t, opB, "link.reconnect_grace", prRefusedGrace.String())

		// A, the acceptor, unpairs B; B's next dial is rejected at once, so the
		// record becomes unreachable without waiting for the 60-second grace.
		disconnectAt := time.Now()
		opA.Call(t, "disconnect_broker", map[string]any{"broker": "hostB.peer"}).MustOK(t)
		entry := prWaitListings(t, harness.EventTimeout, opB, bNode, "hostA.peer", []string{"unreachable"}, time.Time{}, prNotAPeerReason)
		since, err := time.Parse(time.RFC3339, entry.ReachabilitySince)
		if err != nil {
			t.Fatalf("reachability_since is not RFC 3339: %q", entry.ReachabilitySince)
		}
		if since.After(disconnectAt.Add(prRefusalBound)) {
			t.Fatalf("reachability_since %s is later than %s, more than %s after the unpairing at %s; the refusal waited for the grace period",
				entry.ReachabilitySince, disconnectAt.Add(prRefusalBound), prRefusalBound, disconnectAt)
		}

		// REQ-broker-discovery-036: the send states the same reason the detail
		// carries. The not-a-peer reason has "; " of its own, so the whole
		// detail is compared rather than its first text.
		res, _ := srSendWithin(t, b1, "a1@hostA.peer", srMark("reachability-list-refused-"))
		res.MustCode(t, "peer_unreachable")
		if !strings.Contains(res.Text, "latest reason: "+entry.StatusDetail) {
			t.Fatalf("the send error %q does not state %q as its latest reason", res.Text, entry.StatusDetail)
		}
	})
}
