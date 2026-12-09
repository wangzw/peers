//go:build e2e

package e2e

import (
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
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
	// lgrDivisor is the test build's divisor of link.reconnect_max, so the
	// configured one minute takes effect as fifteen seconds. The wait before the
	// cap stays eight seconds at this divisor, and 1.5 times it stays below the
	// divided cap by more than the tolerance, so a backoff that stops at eight
	// seconds is not mistaken for one that reaches the cap.
	lgrDivisor      = 4
	lgrReconnectMax = time.Minute / lgrDivisor

	lgrFirstAttemptBound = time.Second
	// lgrRestoreBoundCap is REQ-broker-pairing-018's 100 s bound after a restore
	// once the waits reached link.reconnect_max.
	lgrRestoreBoundCap = 100 * time.Second
	// lgrRestoreMargin is the five seconds that bound leaves above one and a half
	// waits at the maximum and link.dial_timeout: at the release values, one and
	// a half minutes at the capped wait, five seconds of dial and five seconds of
	// margin make the requirement's 100 seconds.
	lgrRestoreMargin = 5 * time.Second
	// lgrGrowthMargin is the slack today's six-minute growth bound had above the
	// growth formula at the release values. It is kept as an absolute margin so
	// the bound is that formula's value plus it, whatever the divisor.
	lgrGrowthMargin = 65*time.Second + 500*time.Millisecond
	// lgrFixedRestoreDelay is the fixed moment of the short-grace restore: 10 s
	// after the cut, inside the 20 s grace.
	lgrFixedRestoreDelay = 10 * time.Second
	// lgrSimultaneousWindow gives each of the two dialers several rounds at
	// 1 s waits: twelve seconds leave the six waits lgrNotInStepError compares.
	lgrSimultaneousWindow = 12 * time.Second
	// lgrOffsetTolerance is how closely two waits must match to count as the
	// same offset. During link.reconnect_grace a wait is link.reconnect_min plus
	// an offset drawn uniformly from [0, link.reconnect_min/2) = [0, 500 ms), so
	// two independently drawn offsets differ by more than 10 ms with probability
	// above 0.96.
	lgrOffsetTolerance = 10 * time.Millisecond
	// lgrMinOffsetWaits is the number of waits each dialer must show so that all
	// but one of them matching within lgrOffsetTolerance by chance is negligible:
	// six waits give below 1e-6, and a normal run compares ten or more.
	lgrMinOffsetWaits = 6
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

// lgrTestEnv is the environment that divides link.reconnect_max in the test
// build.
var lgrTestEnv = map[string]string{"PEERS_TEST_LINK_WAIT_DIVISOR": fmt.Sprint(lgrDivisor)}

// lgrGrowthWaits returns the waits the backoff produces after the grace period:
// link.reconnect_min doubling up to link.reconnect_max, then two waits at the
// maximum.
func lgrGrowthWaits() []time.Duration {
	var waits []time.Duration
	for interval := lgrReconnectMin; ; interval *= 2 {
		wait := interval
		if wait > lgrReconnectMax {
			wait = lgrReconnectMax
		}
		waits = append(waits, wait)
		if wait == lgrReconnectMax {
			return append(waits, lgrReconnectMax)
		}
	}
}

// lgrGrowthBound is how long the dialer may take to reach two waits at
// link.reconnect_max: the grace period, then each growth wait plus at most half
// of it again in its offset, plus the absolute slack the original bound kept
// above that formula.
var lgrGrowthBound = func() time.Duration {
	bound := lgrGrace + lgrGrowthMargin
	for _, wait := range lgrGrowthWaits() {
		bound += wait + wait/2
	}
	return bound
}()

// lgrMaxRestoreBoundFor is REQ-broker-pairing-018's bound after a restore once
// the waits reached link.reconnect_max: one and a half waits at the maximum,
// link.dial_timeout and lgrRestoreMargin, never above the 100 s the requirement
// states.
func lgrMaxRestoreBoundFor(dialTimeout time.Duration) time.Duration {
	bound := 3*lgrReconnectMax/2 + dialTimeout + lgrRestoreMargin
	if bound > lgrRestoreBoundCap {
		return lgrRestoreBoundCap
	}
	return bound
}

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
		lkStartBroker(t, node, config, lgrTestEnv)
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
	maxRestoreBound := lgrMaxRestoreBoundFor(dialTimeout)
	bProxy, cProxy := c.DialProxy(t, "hostB"), c.DialProxy(t, "hostC")

	// The long cut: the first attempt, the waits of the grace period and the
	// growth to the maximum, then a restore once the maximum was reached.
	cutAt := time.Now()
	c.Cut(t, "hostB", "hostA")
	attempts := lgrWaitForTwoMaxWaits(t, bProxy, cutAt, addrA)
	lgrAssertRedialWaits(t, attempts, cutAt)
	c.Restore(t)
	harness.Eventually(t, maxRestoreBound, "B and A reconnect after the restore past the maximum", func() (bool, string) {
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

// TestLinkGraceRedialWaitBound checks lgrRedialWaitError on constructed
// attempt sequences: one wait inflated by a scheduler pause must pass, while a
// dialer that keeps its doubling backoff inside the grace period or redials
// faster than link.reconnect_min must fail.
func TestLinkGraceRedialWaitBound(t *testing.T) {
	t.Parallel()
	cutAt := time.Now()
	growth := lgrGrowthWaits()
	constantGrace := func() []time.Duration {
		waits := make([]time.Duration, 16)
		for i := range waits {
			waits[i] = 1250 * time.Millisecond
		}
		return waits
	}
	delayed := constantGrace()
	delayed[3] = 1618 * time.Millisecond // one pause above 1.5 × reconnect_min

	cases := []struct {
		name     string
		waits    []time.Duration
		wantFail bool
	}{
		{"one wait delayed by a scheduler pause", append(delayed, growth...), false},
		{"doubling backoff inside the grace period", append([]time.Duration{
			time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second,
		}, growth...), true},
		{"redial faster than reconnect_min", append([]time.Duration{
			500 * time.Millisecond, 500 * time.Millisecond, 500 * time.Millisecond,
		}, growth...), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := lgrRedialWaitError(lgrSyntheticAttempts(cutAt, tc.waits), cutAt)
			if (err != nil) != tc.wantFail {
				t.Fatalf("lgrRedialWaitError = %v, want fail %v", err, tc.wantFail)
			}
		})
	}
}

// lgrSyntheticAttempts returns the first attempt after cutAt and one attempt
// per entry of waits, each closed ten milliseconds after it starts so that
// lgrWaits measures the entry as the wait before the next attempt.
func lgrSyntheticAttempts(cutAt time.Time, waits []time.Duration) []harness.DialConn {
	at := cutAt.Add(500 * time.Millisecond)
	attempts := []harness.DialConn{{At: at, ClosedAt: at.Add(10 * time.Millisecond)}}
	for _, wait := range waits {
		at = attempts[len(attempts)-1].ClosedAt.Add(wait)
		attempts = append(attempts, harness.DialConn{At: at, ClosedAt: at.Add(10 * time.Millisecond)})
	}
	return attempts
}

// lgrAttemptsAt returns one attempt per offset from base, each closed ten
// microseconds after it starts.
func lgrAttemptsAt(base time.Time, offsets []time.Duration) []harness.DialConn {
	attempts := make([]harness.DialConn, len(offsets))
	for i, offset := range offsets {
		at := base.Add(offset)
		attempts[i] = harness.DialConn{At: at, ClosedAt: at.Add(10 * time.Microsecond)}
	}
	return attempts
}

// TestLinkGraceRedialNotInStep checks lgrNotInStepError on constructed attempt
// sequences: absolute times that stay close because independent offsets
// cancelled must pass, two dialers drawing different offsets must pass, and two
// dialers sharing every offset must fail.
func TestLinkGraceRedialNotInStep(t *testing.T) {
	t.Parallel()
	base := time.Now()
	// The attempts a gate run measured when independent offsets cancelled:
	// every pair of absolute times was within 100 ms, but single waits differed
	// by up to 159 ms.
	cancelledB := lgrAttemptsAt(base, []time.Duration{
		0,
		1226729855 * time.Nanosecond,
		2464395996 * time.Nanosecond,
		3953264530 * time.Nanosecond,
		4986898974 * time.Nanosecond,
		6467707544 * time.Nanosecond,
		7867707544 * time.Nanosecond,
	})
	cancelledC := lgrAttemptsAt(base, []time.Duration{
		94132480 * time.Nanosecond,
		1244711033 * time.Nanosecond,
		2528317607 * time.Nanosecond,
		3858100589 * time.Nanosecond,
		5024579162 * time.Nanosecond,
		6431394608 * time.Nanosecond,
		7881394608 * time.Nanosecond,
	})
	// Two dialers sharing every offset, cut ten milliseconds apart.
	shared := []time.Duration{
		500 * time.Millisecond, 1250 * time.Millisecond, 1100 * time.Millisecond,
		1400 * time.Millisecond, 1200 * time.Millisecond, 1300 * time.Millisecond,
	}
	inStepB := lgrSyntheticAttempts(base, shared)
	inStepC := lgrSyntheticAttempts(base.Add(10*time.Millisecond), shared)
	// Two dialers drawing different offsets.
	staggeredB := lgrSyntheticAttempts(base, []time.Duration{
		1000 * time.Millisecond, 1050 * time.Millisecond, 1000 * time.Millisecond,
		1050 * time.Millisecond, 1000 * time.Millisecond, 1050 * time.Millisecond,
	})
	staggeredC := lgrSyntheticAttempts(base, []time.Duration{
		1450 * time.Millisecond, 1400 * time.Millisecond, 1450 * time.Millisecond,
		1400 * time.Millisecond, 1450 * time.Millisecond, 1400 * time.Millisecond,
	})
	cases := []struct {
		name     string
		b, c     []harness.DialConn
		wantFail bool
	}{
		{"absolute times close from cancelling offsets", cancelledB, cancelledC, false},
		{"every offset shared", inStepB, inStepC, true},
		{"different offsets", staggeredB, staggeredC, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := lgrNotInStepError(tc.b, tc.c)
			if (err != nil) != tc.wantFail {
				t.Fatalf("lgrNotInStepError = %v, want fail %v", err, tc.wantFail)
			}
		})
	}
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

// lgrAssertRedialWaits fails t on the first violation lgrRedialWaitError finds
// in the attempt sequence of one dialer cut once.
func lgrAssertRedialWaits(t *testing.T, attempts []harness.DialConn, cutAt time.Time) {
	t.Helper()
	if err := lgrRedialWaitError(attempts, cutAt); err != nil {
		t.Fatal(err)
	}
}

// lgrRedialWaitError checks the attempt sequence of one dialer cut once: the
// first attempt's delay, the median of the waits inside the grace period, and
// the growth to two waits in [link.reconnect_max, 1.5 × link.reconnect_max),
// and returns the first violation, or nil.
func lgrRedialWaitError(attempts []harness.DialConn, cutAt time.Time) error {
	if len(attempts) < 3 {
		return fmt.Errorf("the dialer made %d attempts after the cut, want at least three; attempts: %s",
			len(attempts), lgrFormatAttempts(attempts))
	}
	if first := attempts[0].At.Sub(cutAt); first > lgrFirstAttemptBound+lgrMeasureTolerance {
		return fmt.Errorf("the first attempt came %s after the cut, want within %s; attempts: %s",
			first, lgrFirstAttemptBound, lgrFormatAttempts(attempts))
	}

	graceEnd := cutAt.Add(lgrGrace)
	var graceWaits, grown []time.Duration
	for _, wait := range lgrWaits(attempts) {
		if wait.start.Before(graceEnd) {
			if wait.wait < lgrReconnectMin-lgrMeasureTolerance {
				return fmt.Errorf("a wait inside the grace period was %s, below %s; attempts: %s",
					wait.wait, lgrReconnectMin, lgrFormatAttempts(attempts))
			}
			graceWaits = append(graceWaits, wait.wait)
			continue
		}
		grown = append(grown, wait.wait)
	}
	if len(graceWaits) < 3 {
		return fmt.Errorf("only %d waits began inside the grace period, want at least three; attempts: %s",
			len(graceWaits), lgrFormatAttempts(attempts))
	}
	// A scheduler pause can inflate one measured wait, so the interval is
	// checked by the median of the grace-period waits: a dialer that redials
	// every link.reconnect_min keeps it below 1.5 × link.reconnect_min, while
	// one that keeps its doubling backoff inside the grace period lifts it well
	// above that.
	if median := lgrMedian(graceWaits); median >= 3*lgrReconnectMin/2 {
		return fmt.Errorf("the median wait inside the grace period was %s, at or above 1.5 × %s; waits: %v; attempts: %s",
			median, lgrReconnectMin, graceWaits, lgrFormatAttempts(attempts))
	}
	if len(grown) < 3 {
		return fmt.Errorf("only %d waits began after the grace period, want the growth to the maximum; attempts: %s",
			len(grown), lgrFormatAttempts(attempts))
	}

	firstAtMax, atMax := -1, 0
	for i, wait := range grown {
		if wait >= 3*lgrReconnectMax/2+lgrMeasureTolerance {
			return fmt.Errorf("a wait after the grace period was %s, above 1.5 × %s; attempts: %s",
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
			return fmt.Errorf("a wait fell back to %s after the maximum was reached; waits after the grace period: %v",
				wait, grown)
		}
	}
	if firstAtMax <= 0 {
		return fmt.Errorf("the waits did not grow below %s before reaching it: %v", lgrReconnectMax, grown)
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
		return fmt.Errorf("the waits did not grow: %v", grown)
	}
	if atMax < 2 {
		return fmt.Errorf("%d waits reached %s, want two: %v", atMax, lgrReconnectMax, grown)
	}
	return nil
}

// lgrAssertNotInStep fails t on the first violation lgrNotInStepError finds.
func lgrAssertNotInStep(t *testing.T, b, c []harness.DialConn) {
	t.Helper()
	if err := lgrNotInStepError(b, c); err != nil {
		t.Fatal(err)
	}
}

// lgrNotInStepError checks that two dialers cut together redial with their own
// offsets rather than in step, and returns the first violation, or nil. During
// link.reconnect_grace every wait is link.reconnect_min plus an offset drawn
// independently from [0, link.reconnect_min/2), so two dialers in step keep
// every pair of waits within lgrOffsetTolerance while independent ones differ
// by more on almost every wait. The waits are compared rather than the attempt
// times because independent offsets can cancel across several waits and leave
// every pair of attempts close. One wait may be thrown off by the end of the
// observation window or a scheduler pause, so only two or more waits differing
// show independent offsets.
func lgrNotInStepError(b, c []harness.DialConn) error {
	bWaits, cWaits := lgrWaits(b), lgrWaits(c)
	n := len(bWaits)
	if len(cWaits) < n {
		n = len(cWaits)
	}
	if n < lgrMinOffsetWaits {
		return fmt.Errorf("the dialers made %d and %d waits after the simultaneous cut, want at least %d each; B: %s; C: %s",
			len(bWaits), len(cWaits), lgrMinOffsetWaits, lgrFormatAttempts(b), lgrFormatAttempts(c))
	}
	exceeded := 0
	for i := 0; i < n; i++ {
		if diff := bWaits[i].wait - cWaits[i].wait; diff > lgrOffsetTolerance || diff < -lgrOffsetTolerance {
			exceeded++
		}
	}
	if exceeded <= 1 {
		return fmt.Errorf("all but at most one corresponding wait of the two dialers was within %s, so they redialed in step; B waits: %v; C waits: %v",
			lgrOffsetTolerance, lgrWaitDurations(bWaits), lgrWaitDurations(cWaits))
	}
	return nil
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

// lgrWaitDurations returns the durations of waits for a failure message.
func lgrWaitDurations(waits []lgrWait) []time.Duration {
	durations := make([]time.Duration, len(waits))
	for i, wait := range waits {
		durations[i] = wait.wait
	}
	return durations
}

// lgrMedian returns the median of d, or zero when d is empty.
func lgrMedian(d []time.Duration) time.Duration {
	if len(d) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), d...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	middle := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[middle]
	}
	return (sorted[middle-1] + sorted[middle]) / 2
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
