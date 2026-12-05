//go:build e2e

package e2e

import (
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// lgrMeasureTolerance is the slack a measured wait is compared with: the
	// proxy stamps an attempt's start and close at its control boundary while
	// the product arms its timer after it sees the failure, so scheduling adds a
	// small delay. It is well below the 500 ms that link.reconnect_min's offset
	// range spans.
	lgrMeasureTolerance = 100 * time.Millisecond

	lgrGrace        = 20 * time.Second
	lgrReconnectMin = time.Second
	lgrReconnectMax = time.Minute

	lgrFirstAttemptBound = time.Second
	// lgrGrowthBound covers the 20 s grace and the growth after it: intervals
	// 1, 2, 4, 8, 16, 32, 60 and 60 s plus at most half of each in its offset.
	lgrGrowthBound = 6 * time.Minute
	// lgrMaxRestoreBound is REQ-broker-pairing-018's 100 s bound after a restore
	// once the waits reached link.reconnect_max.
	lgrMaxRestoreBound = 100 * time.Second
	// lgrFixedRestoreDelay is the fixed moment of the short-grace restore: 10 s
	// after the cut, inside the 20 s grace.
	lgrFixedRestoreDelay = 10 * time.Second
	// lgrSimultaneousWindow gives each of the two dialers several rounds at
	// 1 s waits.
	lgrSimultaneousWindow = 8 * time.Second
	// lgrPollInterval paces the one observation that runs for minutes.
	lgrPollInterval = 500 * time.Millisecond
	// lgrRoundGap separates a round's attempts from the next round's: within a
	// round the next address follows the previous close at once, while between
	// rounds the dialer waits link.reconnect_min minus the measurement tolerance.
	lgrRoundGap = 500 * time.Millisecond
	// lgrRecoveryMargin is the three seconds REQ-broker-pairing-018 allows above
	// link.dial_timeout after a restore: a round in progress finishes its
	// remaining addresses, then the next round dials the restored address.
	lgrRecoveryMargin = 3 * time.Second
)

// TestLinkGraceRedial checks REQ-broker-pairing-018: after a link goes down the
// dialer tries again after only an offset and then waits link.reconnect_min for
// link.reconnect_grace, its waits grow to link.reconnect_max afterwards, a path
// restored inside the grace period comes back within link.dial_timeout plus
// three seconds, and two dialers cut together do not redial in step.
func TestLinkGraceRedial(t *testing.T) {
	c := harness.Up(t, harness.TopoFlat(3))
	aNode, bNode, cNode := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
	config := harness.ConfigYAML("link:\n  reconnect_min: 1s\n  reconnect_max: 1m\n  reconnect_grace: 20s\n")
	for _, node := range []*harness.Node{aNode, bNode, cNode} {
		lkStartBroker(t, node, config)
	}
	opA, opB, opC := lkOperator(t, aNode), lkOperator(t, bNode), lkOperator(t, cNode)
	defer opA.End(t)
	defer opB.End(t)
	defer opC.End(t)

	addrA := c.PublicAddr("hostA", "17443")

	keyB := lkCreateKey(t, opA)
	lkConnect(t, opB, addrA, keyB.Key).MustOK(t)
	lkWaitConnected(t, bNode, "hostA.peer", harness.EventTimeout)
	lkWaitConnected(t, aNode, "hostB.peer", harness.EventTimeout)

	keyC := lkCreateKey(t, opA)
	lkConnect(t, opC, addrA, keyC.Key).MustOK(t)
	lkWaitConnected(t, cNode, "hostA.peer", harness.EventTimeout)
	lkWaitConnected(t, aNode, "hostC.peer", harness.EventTimeout)

	// A advertises one address and B holds no relay key, so each attempt is one
	// round and a measured wait is a whole backoff interval.
	lgrAssertSingleCandidate(t, "B", bNode, "hostA.peer", addrA)
	lgrAssertSingleCandidate(t, "C", cNode, "hostA.peer", addrA)

	dialTimeout := lgrConfigDuration(t, "B", bNode, "link.dial_timeout")
	recoveryBound := dialTimeout + lgrRecoveryMargin
	bProxy, cProxy := c.DialProxy(t, "hostB"), c.DialProxy(t, "hostC")

	// The long cut: the first attempt, the waits of the grace period and the
	// growth to the maximum, then a restore once the maximum was reached.
	cutAt := time.Now()
	c.Cut(t, "hostB", "hostA")
	attempts := lgrWaitForTwoMaxWaits(t, bProxy, cutAt, addrA)
	lgrAssertRedialWaits(t, attempts, cutAt)
	c.Restore(t)
	harness.Eventually(t, lgrMaxRestoreBound, "B and A reconnect after the restore past the maximum", func() (bool, string) {
		b := lkStatus(t, bNode, "hostA.peer")
		a := lkStatus(t, aNode, "hostB.peer")
		return b == localpb.BrokerStatus_BROKER_STATUS_CONNECTED && a == localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
			fmt.Sprintf("B sees A as %s, A sees B as %s", b, a)
	})

	// A separate cut restored at a fixed moment inside the grace period: both
	// sides must come back within link.dial_timeout plus three seconds.
	fixedCutAt := time.Now()
	c.Cut(t, "hostB", "hostA")
	time.Sleep(time.Until(fixedCutAt.Add(lgrFixedRestoreDelay)))
	c.Restore(t)
	harness.Eventually(t, recoveryBound, "B and A reconnect within the grace period", func() (bool, string) {
		b := lkStatus(t, bNode, "hostA.peer")
		a := lkStatus(t, aNode, "hostB.peer")
		return b == localpb.BrokerStatus_BROKER_STATUS_CONNECTED && a == localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
			fmt.Sprintf("B sees A as %s, A sees B as %s", b, a)
	})

	// Two dialers cut together. BlockPair rather than Cut: Cut carries one pair
	// per cluster.
	cutBothAt := time.Now()
	undoB := c.BlockPair(t, "hostA", "hostB")
	undoC := c.BlockPair(t, "hostA", "hostC")
	time.Sleep(lgrSimultaneousWindow)
	bAttempts := lgrAttemptsTo(lgrAttemptsSince(t, bProxy, cutBothAt), addrA)
	cAttempts := lgrAttemptsTo(lgrAttemptsSince(t, cProxy, cutBothAt), addrA)
	undoB()
	undoC()
	lgrAssertNotInStep(t, bAttempts, cAttempts)

	harness.Eventually(t, harness.EventTimeout, "both links return after the simultaneous cut", func() (bool, string) {
		b := lkStatus(t, bNode, "hostA.peer")
		c := lkStatus(t, cNode, "hostA.peer")
		return b == localpb.BrokerStatus_BROKER_STATUS_CONNECTED && c == localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
			fmt.Sprintf("B sees A as %s, C sees A as %s", b, c)
	})
}

// lgrAssertSingleCandidate fails unless node holds exactly one direct address
// for alias, the one the test paired through.
func lgrAssertSingleCandidate(t *testing.T, label string, node *harness.Node, alias, addr string) {
	t.Helper()
	peer, ok := lkFindPeer(lkPeers(t, node), alias)
	if !ok {
		t.Fatalf("%s does not list %s", label, alias)
	}
	addrs := peer.GetAdvertisedAddresses()
	if len(addrs) != 1 || addrs[0].GetKind() != "direct" || addrs[0].GetAddr() != addr {
		t.Fatalf("%s sees %v for %s, want one direct address %s", label, lkAddressStrings(addrs), alias, addr)
	}
}

// lgrConfigDuration returns the value of the duration key in the running
// Broker's configuration, which includes a default the file does not set.
func lgrConfigDuration(t *testing.T, label string, node *harness.Node, key string) time.Duration {
	t.Helper()
	resp, detail := node.Oracle().GetConfig(t, key)
	if detail != nil {
		t.Fatalf("get_config %s on %s: %s", key, label, detail.GetMessage())
	}
	entries := resp.GetEntries()
	if len(entries) != 1 {
		t.Fatalf("get_config %s on %s returned %d entries, want one", key, label, len(entries))
	}
	value := entries[0].GetValue().GetDurationValue()
	if value == nil {
		t.Fatalf("get_config %s on %s is not a duration", key, label)
	}
	return value.AsDuration()
}

// lgrWaitForTwoMaxWaits returns the dialer's attempts to targets once two of
// its waits since cutAt lie in [link.reconnect_max, 1.5 × link.reconnect_max).
func lgrWaitForTwoMaxWaits(t *testing.T, proxy *harness.DialProxy, cutAt time.Time, targets ...string) []harness.DialConn {
	t.Helper()
	deadline := time.Now().Add(lgrGrowthBound)
	for {
		attempts := lgrAttemptsTo(lgrAttemptsSince(t, proxy, cutAt), targets...)
		atMax := 0
		for _, wait := range lgrWaits(attempts) {
			if wait.wait >= lgrReconnectMax-lgrMeasureTolerance {
				atMax++
			}
		}
		if atMax >= 2 {
			return attempts
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("the dialer reached %d waits at or above %s within %s, want two; attempts: %s",
				atMax, lgrReconnectMax, lgrGrowthBound, lgrFormatAttempts(attempts))
		}
		time.Sleep(lgrPollInterval)
	}
}

// lgrAttemptsTo returns the attempts whose target is one of targets.
func lgrAttemptsTo(attempts []harness.DialConn, targets ...string) []harness.DialConn {
	want := make(map[string]bool, len(targets))
	for _, target := range targets {
		want[target] = true
	}
	kept := make([]harness.DialConn, 0, len(attempts))
	for _, attempt := range attempts {
		if want[attempt.Target] {
			kept = append(kept, attempt)
		}
	}
	return kept
}

// lgrAssertRedialWaits checks the attempt sequence of one dialer cut once: the
// first attempt's delay, the waits inside the grace period, and the growth to
// two waits in [link.reconnect_max, 1.5 × link.reconnect_max).
func lgrAssertRedialWaits(t *testing.T, attempts []harness.DialConn, cutAt time.Time) {
	t.Helper()
	if len(attempts) < 3 {
		t.Fatalf("the dialer made %d attempts after the cut, want at least three; attempts: %s",
			len(attempts), lgrFormatAttempts(attempts))
	}
	if first := attempts[0].At.Sub(cutAt); first > lgrFirstAttemptBound+lgrMeasureTolerance {
		t.Fatalf("the first attempt came %s after the cut, want within %s; attempts: %s",
			first, lgrFirstAttemptBound, lgrFormatAttempts(attempts))
	}

	graceEnd := cutAt.Add(lgrGrace)
	var grown []time.Duration
	for _, wait := range lgrWaits(attempts) {
		if wait.start.Before(graceEnd) {
			if wait.wait < lgrReconnectMin-lgrMeasureTolerance || wait.wait >= 3*lgrReconnectMin/2+lgrMeasureTolerance {
				t.Fatalf("a wait inside the grace period was %s, want between %s and %s; attempts: %s",
					wait.wait, lgrReconnectMin, 3*lgrReconnectMin/2, lgrFormatAttempts(attempts))
			}
			continue
		}
		grown = append(grown, wait.wait)
	}
	if len(grown) < 3 {
		t.Fatalf("only %d waits began after the grace period, want the growth to the maximum; attempts: %s",
			len(grown), lgrFormatAttempts(attempts))
	}

	firstAtMax, atMax := -1, 0
	for i, wait := range grown {
		if wait >= 3*lgrReconnectMax/2+lgrMeasureTolerance {
			t.Fatalf("a wait after the grace period was %s, above 1.5 × %s; attempts: %s",
				wait, lgrReconnectMax, lgrFormatAttempts(attempts))
		}
		if wait >= lgrReconnectMax-lgrMeasureTolerance {
			if firstAtMax < 0 {
				firstAtMax = i
			}
			atMax++
			continue
		}
		if firstAtMax >= 0 {
			t.Fatalf("a wait fell back to %s after the maximum was reached; waits after the grace period: %v",
				wait, grown)
		}
	}
	if firstAtMax <= 0 {
		t.Fatalf("the waits did not grow below %s before reaching it: %v", lgrReconnectMax, grown)
	}
	// A wait that began within a few milliseconds of the true grace end is
	// classified here as grown but still carries the min interval, so two
	// consecutive min-band waits may not increase.
	minBand := 3*lgrReconnectMin/2 + lgrMeasureTolerance
	for i := 1; i < firstAtMax; i++ {
		if grown[i] > grown[i-1] {
			continue
		}
		if grown[i] < minBand && grown[i-1] < minBand {
			continue
		}
		t.Fatalf("the waits did not grow: %v", grown)
	}
	if atMax < 2 {
		t.Fatalf("%d waits reached %s, want two: %v", atMax, lgrReconnectMax, grown)
	}
}

// lgrAssertNotInStep fails unless some corresponding attempt of the two dialers
// after their simultaneous cut lies more than lgrMeasureTolerance apart.
func lgrAssertNotInStep(t *testing.T, b, c []harness.DialConn) {
	t.Helper()
	n := len(b)
	if len(c) < n {
		n = len(c)
	}
	if n < 2 {
		t.Fatalf("the dialers made %d and %d attempts after the simultaneous cut, want at least two each; B: %s; C: %s",
			len(b), len(c), lgrFormatAttempts(b), lgrFormatAttempts(c))
	}
	for i := 0; i < n; i++ {
		if diff := b[i].At.Sub(c[i].At); diff > lgrMeasureTolerance || diff < -lgrMeasureTolerance {
			return
		}
	}
	t.Fatalf("every corresponding attempt of the two dialers was within %s; B: %s; C: %s",
		lgrMeasureTolerance, lgrFormatAttempts(b), lgrFormatAttempts(c))
}

// lgrAttemptsSince returns the product dials the proxy received at or after
// since, in the order they started.
func lgrAttemptsSince(t *testing.T, proxy *harness.DialProxy, since time.Time) []harness.DialConn {
	t.Helper()
	var attempts []harness.DialConn
	for _, attempt := range proxy.Attempts() {
		if !attempt.At.Before(since) {
			attempts = append(attempts, attempt)
		}
	}
	sort.Slice(attempts, func(i, j int) bool { return attempts[i].At.Before(attempts[j].At) })
	return attempts
}

// lgrWait is one measured wait between consecutive attempts.
type lgrWait struct {
	start time.Time
	wait  time.Duration
}

// lgrWaits returns the waits between consecutive attempts. An attempt with no
// close time is the connection still open, so there is no wait after it.
func lgrWaits(attempts []harness.DialConn) []lgrWait {
	var waits []lgrWait
	for i := 1; i < len(attempts); i++ {
		previous := attempts[i-1]
		if previous.ClosedAt.IsZero() {
			continue
		}
		waits = append(waits, lgrWait{start: previous.ClosedAt, wait: attempts[i].At.Sub(previous.ClosedAt)})
	}
	return waits
}

// lgrFormatAttempts renders attempts for a failure message.
func lgrFormatAttempts(attempts []harness.DialConn) string {
	parts := make([]string, 0, len(attempts))
	for _, attempt := range attempts {
		closed := "-"
		if !attempt.ClosedAt.IsZero() {
			closed = attempt.ClosedAt.Format(time.RFC3339Nano)
		}
		parts = append(parts, fmt.Sprintf("%s %s at %s closed %s", attempt.Target, attempt.Outcome,
			attempt.At.Format(time.RFC3339Nano), closed))
	}
	return strings.Join(parts, "; ")
}
