//go:build e2e

package relayreg

import (
	"fmt"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// bandwidthDrain is how long each connection writes at full speed; at the
// limits below it leaves far more queued than the relay can drain before the
// connection closes.
const bandwidthDrain = 2 * time.Second

// relayWaitDivisor divides the waits that measure the relay engine's divided
// durations in the summary, bandwidth and usage tests. The relay reads it as
// PEERS_TEST_RELAY_TIME_DIVISOR, which a peers_testenv build divides the
// heartbeat, the per-minute tasks, the usage interval, the data-connection
// limits and the control-frame window by.
const relayWaitDivisor = 10

// relayTimeFactorEnv is the relay environment that divides its real-time waits
// by relayWaitDivisor.
func relayTimeFactorEnv() map[string]string {
	return map[string]string{"PEERS_TEST_RELAY_TIME_DIVISOR": fmt.Sprint(relayWaitDivisor)}
}

const (
	// sharedTargetUserRate is U's (erin's) bandwidth limit and
	// sharedTargetPeerRate is V's (bob's), matching the user_limits below. V is
	// below U so that charging V for B's transfer would slow B below U's limit.
	sharedTargetUserRate = 131072
	sharedTargetPeerRate = 32768
	// sharedTargetDrainBytes spends four seconds of V's bandwidth on another
	// connection before B sends.
	sharedTargetDrainBytes = 4 * sharedTargetPeerRate
	// sharedTargetTransferBytes is four seconds of U's bandwidth, enough that
	// the measured rate reflects U's limit rather than a burst from a full
	// bucket.
	sharedTargetTransferBytes = 4 * sharedTargetUserRate
)

// TestREQRelay066_BandwidthThrottlesAndStaysOpen checks the acceptance cases of
// REQ-relay-066 where a per-user limit slows a side and the connection stays
// open, and that a transfer is charged to the relay user of the side that sends
// it only. The shared-target case first spends V's whole bandwidth on another
// connection of V's, then measures B's end-to-end rate to A: a relay that
// charged the target's bucket for those bytes would slow B below U's limit.
func TestREQRelay066_BandwidthThrottlesAndStaysOpen(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob", "carol", "dave", "erin", "frank", "grace"}},
		RelayConfig: map[string]string{"relay1": `user_limits:
  alice:
    bandwidth: 131072
  bob:
    bandwidth: 32768
  carol:
    bandwidth: 32768
  dave:
    bandwidth: 131072
  erin:
    bandwidth: 131072
  frank:
    bandwidth: 131072
  grace:
    bandwidth: 131072
`},
	})
	rn := rc.relay(t, "relay1")

	// openPair opens a relayed connection from dialerKey to a target of
	// targetKey and returns both legs.
	openPair := func(t *testing.T, name, dialerKey, targetKey string) (string, string) {
		t.Helper()
		id, reg := openDataplaneTarget(t, rc.c, "hostA", rn, name, targetKey, true)
		leg := openDataplaneDial(t, rc.c, "hostA", rn, dialerKey, id, false)
		if leg.Answer.Kind != "joined" {
			t.Fatalf("the dial answered %q (%s), want joined", leg.Answer.Kind, leg.Answer.Reason)
		}
		return leg.Leg, waitDialAccept(t, rc.c, "hostA", reg.Leg)
	}

	t.Run("target lower", func(t *testing.T) {
		leg, accept := openPair(t, "bwTargetLower", rc.key(t, "relay1", "alice"), rc.key(t, "relay1", "bob"))
		pumpRelayLeg(t, rc, leg)
		if events := rc.c.RelayClientEvents(t, "hostA", leg); events.Closed {
			t.Errorf("the connection throttled to the target user's limit closed")
		}
		// Closing the accept leg ends the copy at once, so the record is
		// written without draining the slow connection's buffered data.
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
		harness.WaitRelayThrottledRecord(t, harness.EventTimeout, "alice", "bob", relayRecords(t, rn))
	})

	t.Run("dialer lower", func(t *testing.T) {
		leg, accept := openPair(t, "bwDialerLower", rc.key(t, "relay1", "carol"), rc.key(t, "relay1", "dave"))
		pumpRelayLeg(t, rc, leg)
		if events := rc.c.RelayClientEvents(t, "hostA", leg); events.Closed {
			t.Errorf("the connection throttled to the dialer user's limit closed")
		}
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
		harness.WaitRelayThrottledRecord(t, harness.EventTimeout, "carol", "dave", relayRecords(t, rn))
	})

	t.Run("shared target bucket", func(t *testing.T) {
		// V (bob) spends its whole bandwidth on another relayed connection
		// first, so its bucket is empty when B sends.
		drain, drainAccept := openPair(t, "bwDrainTarget", rc.key(t, "relay1", "bob"), rc.key(t, "relay1", "bob"))
		drainStart := time.Now()
		rc.c.RelayClientSend(t, "hostA", drain, sharedTargetDrainBytes, 0)
		harness.Eventually(t, harness.EventTimeout, "V's other connection to carry its whole bucket", func() (bool, string) {
			if got := rc.c.RelayClientStats(t, "hostA", drainAccept).BytesRead; got < sharedTargetDrainBytes {
				return false, fmt.Sprintf("the other connection has carried %d of %d bytes", got, sharedTargetDrainBytes)
			}
			return true, ""
		})
		if min := time.Duration(sharedTargetDrainBytes/sharedTargetPeerRate) * time.Second / 2; time.Since(drainStart) < min {
			t.Fatalf("V's other connection carried its whole bucket in %v, below %v, so its bandwidth was not spent", time.Since(drainStart), min)
		}

		// B (erin, U's key) sends to A (bob's registration, V). The bytes are
		// charged to U alone, so V having spent its whole bandwidth must not
		// slow this transfer below U's limit less the tolerance.
		leg, accept := openPair(t, "bwSharedTarget", rc.key(t, "relay1", "erin"), rc.key(t, "relay1", "bob"))
		start := time.Now()
		if written := rc.c.RelayClientSend(t, "hostA", leg, sharedTargetTransferBytes, 0); written != sharedTargetTransferBytes {
			t.Fatalf("B sent %d bytes of %d", written, sharedTargetTransferBytes)
		}
		harness.Eventually(t, harness.EventTimeout, "A to receive B's whole transfer", func() (bool, string) {
			if got := rc.c.RelayClientStats(t, "hostA", accept).BytesRead; got < sharedTargetTransferBytes {
				return false, fmt.Sprintf("A has read %d of %d bytes", got, sharedTargetTransferBytes)
			}
			return true, ""
		})
		rate := float64(sharedTargetTransferBytes) / time.Since(start).Seconds()
		if min := float64(sharedTargetUserRate) * 3 / 4; rate < min {
			t.Fatalf("B to A ran at %.0f bytes per second, below U's %d limit less tolerance %.0f: the relay charged the target's bandwidth", rate, sharedTargetUserRate, min)
		}
		if events := rc.c.RelayClientEvents(t, "hostA", leg); events.Closed {
			t.Errorf("the connection charged to the sender closed")
		}
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
		rc.c.RelayClientClose(t, "hostA", drainAccept)
		rc.c.RelayClientClose(t, "hostA", drain)
	})

	t.Run("target sends under a lower dialer limit", func(t *testing.T) {
		// U (carol) has the lower limit, but V (dave) is the sender, so the
		// transfer must run at V's limit and not be compressed to U's.
		leg, accept := openPair(t, "bwTargetSends", rc.key(t, "relay1", "carol"), rc.key(t, "relay1", "dave"))
		const total = int64(4 * 131072)
		start := time.Now()
		if written := rc.c.RelayClientSend(t, "hostA", accept, total, 32768); written != total {
			t.Fatalf("the target sent %d bytes of %d", written, total)
		}
		harness.Eventually(t, harness.EventTimeout, "the dialer to receive the target's transfer", func() (bool, string) {
			if got := rc.c.RelayClientStats(t, "hostA", leg).BytesRead; got < total {
				return false, fmt.Sprintf("the dialer has read %d of %d bytes", got, total)
			}
			return true, ""
		})
		rate := float64(total) / time.Since(start).Seconds()
		if min := float64(131072) * 3 / 4; rate < min {
			t.Fatalf("the target to dialer transfer ran at %.0f bytes per second, below V's 131072 limit less tolerance %.0f: the relay charged the dialer's bandwidth", rate, min)
		}
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
	})

	t.Run("each direction charges its own sender", func(t *testing.T) {
		leg, accept := openPair(t, "bwChargeSides", rc.key(t, "relay1", "frank"), rc.key(t, "relay1", "grace"))
		beforeFrank := usageBytesSent(t, rn, "frank")
		beforeGrace := usageBytesSent(t, rn, "grace")
		const (
			n = int64(3 * 32768) // frank, the dialer, sends n
			m = int64(5 * 32768) // grace, the target, sends m
		)
		if written := rc.c.RelayClientSend(t, "hostA", leg, n, 32768); written != n {
			t.Fatalf("the dialer sent %d bytes of %d", written, n)
		}
		if written := rc.c.RelayClientSend(t, "hostA", accept, m, 32768); written != m {
			t.Fatalf("the target sent %d bytes of %d", written, m)
		}
		harness.Eventually(t, harness.EventTimeout, "each side to receive the other's bytes", func() (bool, string) {
			toDialer := rc.c.RelayClientStats(t, "hostA", leg).BytesRead
			toTarget := rc.c.RelayClientStats(t, "hostA", accept).BytesRead
			return toDialer >= m && toTarget >= n, fmt.Sprintf("dialer read %d of %d, target read %d of %d", toDialer, m, toTarget, n)
		})
		afterFrank := waitUsageBytesGrew(t, rn, "frank", beforeFrank+n-1)
		afterGrace := waitUsageBytesGrew(t, rn, "grace", beforeGrace+m-1)
		if grown := afterFrank.BytesSent - beforeFrank; grown != n {
			t.Errorf("frank's sent bytes grew %d, want the %d the dialer sent", grown, n)
		}
		if grown := afterGrace.BytesSent - beforeGrace; grown != m {
			t.Errorf("grace's sent bytes grew %d, want the %d the target sent", grown, m)
		}
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
	})
}

// usageBytesSent returns user's bytes_sent from the relay status record, zero
// when the record does not list the user yet.
func usageBytesSent(t *testing.T, rn *harness.RelayNode, user string) int64 {
	t.Helper()
	for _, record := range mustStatus(t, rn).Usage {
		if record.User == user {
			return record.BytesSent
		}
	}
	return 0
}

const (
	// longWaitPayload is the message the relay forwards: 32 KiB, the largest its
	// frame buffer holds.
	longWaitPayload = 32 << 10
	// longWaitExpected is the release forwarding time, about 64 seconds, divided
	// by the factor.
	longWaitExpected = 64 * time.Second / relayWaitDivisor
	// longWaitRate is the relay user's bandwidth limit under the factor, derived
	// from the two above and the token bucket rather than by dividing the
	// payload, which cannot grow past the frame buffer. The bucket holds one
	// undivided second of the rate and starts full, so the 32 KiB message takes
	// 32 KiB/longWaitRate - 1s to forward. Sizing the rate so that time is
	// longWaitExpected keeps the message inside today's 55-100s window divided
	// by the factor and above the divided write timeout (30s/10) and frame
	// timeout (60s/10) by today's margin:
	//   32 KiB / (6.4s + 1s) = 4428 bytes per second.
	longWaitRate = longWaitPayload * 1000 / int((longWaitExpected+time.Second)/time.Millisecond)
)

// TestREQRelay066_LongWaitKeepsConnection checks that one message at a relay
// user's bandwidth limit is forwarded in full after the divided wait and that
// the connection stays open through it. The rate and the payload are derived so
// the message outlasts the divided write and frame timeouts by the release
// margin.
func TestREQRelay066_LongWaitKeepsConnection(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob"}},
		RelaySpec: map[string]harness.RelayNodeSpec{
			"relay1": {Env: relayTimeFactorEnv()},
		},
		RelayConfig: map[string]string{"relay1": fmt.Sprintf(`relay:
  bandwidth: 1073741824
user_limits:
  alice:
    bandwidth: %d
  bob:
    bandwidth: 1073741824
`, longWaitRate)},
	})
	rn := rc.relay(t, "relay1")
	id, reg := openDataplaneTarget(t, rc.c, "hostA", rn, "bw066long", rc.key(t, "relay1", "bob"), true)
	leg := openDataplaneDial(t, rc.c, "hostA", rn, rc.key(t, "relay1", "alice"), id, false)
	if leg.Answer.Kind != "joined" {
		t.Fatalf("the dial answered %q (%s), want joined", leg.Answer.Kind, leg.Answer.Reason)
	}
	accept := waitDialAccept(t, rc.c, "hostA", reg.Leg)
	payload := make([]byte, longWaitPayload)
	started := time.Now()
	rc.c.RelayClientWrite(t, "hostA", leg.Leg, payload)
	harness.Eventually(t, 3*time.Minute/relayWaitDivisor, "the target to read the whole message", func() (bool, string) {
		stats := rc.c.RelayClientStats(t, "hostA", accept)
		return stats.BytesRead >= int64(len(payload)), fmt.Sprintf("the target read %d of %d bytes", stats.BytesRead, len(payload))
	})
	elapsed := time.Since(started)
	if elapsed < 55*time.Second/relayWaitDivisor || elapsed > 100*time.Second/relayWaitDivisor {
		t.Errorf("the message at the divided rate took %s, want about %s", elapsed, longWaitExpected)
	}
	if rc.c.RelayClientEvents(t, "hostA", leg.Leg).Closed {
		t.Errorf("the connection closed while it waited for bandwidth")
	}
}

// TestREQRelay091_RelayWideBandwidth checks that relay.bandwidth caps the bytes
// the relay forwards in total across relayed connections, each connection
// getting a share, and that no connection is closed for it.
func TestREQRelay091_RelayWideBandwidth(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob"}},
		RelayConfig: map[string]string{"relay1": `relay:
  bandwidth: 1048576
user_limits:
  alice:
    bandwidth: 2097152
  bob:
    bandwidth: 2097152
`},
	})
	rn := rc.relay(t, "relay1")

	firstTarget, firstReg := openDataplaneTarget(t, rc.c, "hostA", rn, "bw091a", rc.key(t, "relay1", "alice"), true)
	first := openDataplaneDial(t, rc.c, "hostA", rn, rc.key(t, "relay1", "bob"), firstTarget, false)
	if first.Answer.Kind != "joined" {
		t.Fatalf("the first dial answered %q (%s), want joined", first.Answer.Kind, first.Answer.Reason)
	}
	firstAccept := waitDialAccept(t, rc.c, "hostA", firstReg.Leg)
	secondTarget, secondReg := openDataplaneTarget(t, rc.c, "hostA", rn, "bw091b", rc.key(t, "relay1", "bob"), true)
	second := openDataplaneDial(t, rc.c, "hostA", rn, rc.key(t, "relay1", "alice"), secondTarget, false)
	if second.Answer.Kind != "joined" {
		t.Fatalf("the second dial answered %q (%s), want joined", second.Answer.Kind, second.Answer.Reason)
	}
	secondAccept := waitDialAccept(t, rc.c, "hostA", secondReg.Leg)
	waitRelayedConnections(t, rn, 2)

	before := userUsage(t, rn, "alice")
	beforeBob := userUsage(t, rn, "bob")
	const window = 10 * time.Second
	done := make(chan struct{}, 2)
	go func() {
		rc.c.RelayClientPump(t, "hostA", first.Leg, harness.RelayClientPumpSpec{Duration: window})
		done <- struct{}{}
	}()
	go func() {
		rc.c.RelayClientPump(t, "hostA", second.Leg, harness.RelayClientPumpSpec{Duration: window})
		done <- struct{}{}
	}()
	<-done
	<-done

	// The usage counters refresh at the record's writes; wait until they have
	// moved past the pumps.
	after := waitUsageBytesGrew(t, rn, "alice", before.BytesSent)
	afterBob := waitUsageBytesGrew(t, rn, "bob", beforeBob.BytesSent)
	grown := (after.BytesSent - before.BytesSent) + (afterBob.BytesSent - beforeBob.BytesSent)
	// The relay starts with a full second's bucket, and the status counters are
	// sampled around the window.
	if grown > int64(window/time.Second+2)*1048576 {
		t.Errorf("the two connections forwarded %d bytes in %s, over the relay's 1 MiB/s", grown, window)
	}
	if after.BytesSent == before.BytesSent || afterBob.BytesSent == beforeBob.BytesSent {
		t.Errorf("a connection got no share: alice grew %d, bob grew %d",
			after.BytesSent-before.BytesSent, afterBob.BytesSent-beforeBob.BytesSent)
	}
	for _, leg := range []string{first.Leg, second.Leg, firstAccept, secondAccept} {
		if rc.c.RelayClientEvents(t, "hostA", leg).Closed {
			t.Errorf("a relayed connection closed under the relay-wide bandwidth limit")
		}
	}
}

// waitUsageBytesGrew waits until the status record's usage entry for user
// reports more bytes sent than before and returns it.
func waitUsageBytesGrew(t *testing.T, rn *harness.RelayNode, user string, before int64) harness.RelayUsageRecord {
	t.Helper()
	var usage harness.RelayUsageRecord
	harness.Eventually(t, harness.EventTimeout, "the usage of "+user+" to grow", func() (bool, string) {
		for _, record := range mustStatus(t, rn).Usage {
			if record.User == user {
				usage = record
				return record.BytesSent > before, fmt.Sprintf("%d bytes sent", record.BytesSent)
			}
		}
		return false, "no usage entry"
	})
	return usage
}

// mustStatus reads the relay's status record and fails the test without one.
func mustStatus(t *testing.T, rn *harness.RelayNode) harness.RelayStatus {
	t.Helper()
	status, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record")
	}
	return status
}

// TestREQRelay092_BandwidthMinimumCost checks the relay's cost rules against
// the bandwidth limits: a message costs at least 512 bytes, an empty message, a
// fragmented one and too many control frames are protocol errors, and usage
// counts payload bytes only.
func TestREQRelay092_BandwidthMinimumCost(t *testing.T) {
	// The bound is derived from the user's limit, REQ-relay-092's minimum cost,
	// the bucket's one-second depth and the rounding in messages; the socket-buffer
	// allowance is a measured tolerance (see the one-byte subtest).
	const (
		// aliceLimit is alice's bandwidth limit in bytes per second, from the relay
		// configuration below.
		aliceLimit = 65536
		// minMessageCost is REQ-relay-092's minimum cost of one message, in bytes.
		minMessageCost = 512
		// bucketSeconds is how many seconds of the limit the token bucket holds.
		bucketSeconds = 1
		// roundingMessages covers the rounding between the elapsed clock and the
		// bucket.
		roundingMessages = 4
		// socketBufferMessages bounds the one-byte frames the target had not decoded
		// when its read is sampled after the close and usage wait: over 20 runs usage
		// exceeded that read by at most 2 bytes.
		socketBufferMessages = 16
	)
	const messagesPerSecond = aliceLimit / minMessageCost
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob"}},
		RelaySpec: map[string]harness.RelayNodeSpec{
			"relay1": {Env: relayTimeFactorEnv()},
		},
		RelayConfig: map[string]string{"relay1": fmt.Sprintf(`relay:
  bandwidth: 1073741824
user_limits:
  alice:
    bandwidth: %d
  bob:
    bandwidth: 1073741824
`, aliceLimit)},
	})
	rn := rc.relay(t, "relay1")
	aliceKey := rc.key(t, "relay1", "alice")
	bobKey := rc.key(t, "relay1", "bob")

	openPair := func(t *testing.T, name string) (string, string) {
		t.Helper()
		id, reg := openDataplaneTarget(t, rc.c, "hostA", rn, name, bobKey, true)
		leg := openDataplaneDial(t, rc.c, "hostA", rn, aliceKey, id, false)
		if leg.Answer.Kind != "joined" {
			t.Fatalf("the dial answered %q (%s), want joined", leg.Answer.Kind, leg.Answer.Reason)
		}
		accept := waitDialAccept(t, rc.c, "hostA", reg.Leg)
		return leg.Leg, accept
	}
	waitProtocolClose := func(t *testing.T, leg, what string) {
		t.Helper()
		harness.Eventually(t, harness.EventTimeout, what+" to close", func() (bool, string) {
			events := rc.c.RelayClientEvents(t, "hostA", leg)
			if !events.Closed {
				return false, "the leg is open"
			}
			return events.CloseCode == 4004, fmt.Sprintf("close code %d", events.CloseCode)
		})
	}
	bytesRead := func(t *testing.T, leg string) int64 {
		t.Helper()
		return rc.c.RelayClientStats(t, "hostA", leg).BytesRead
	}

	t.Run("one-byte messages cost at least 512 bytes", func(t *testing.T) {
		before := usageBytesSent(t, rn, "alice")
		leg, accept := openPair(t, "bw092one")
		started := time.Now()
		rc.c.RelayClientFlood(t, "hostA", leg, 1, 10*time.Second)
		elapsed := time.Since(started)
		// Close both legs so the relay stops forwarding what the flood queued; what
		// it forwarded within the window is what the minimum cost bounds.
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
		// Usage charges each one-byte message as the relay reads it; the target read
		// every message the relay forwarded but for the frames it has not yet
		// decoded when its read is sampled after the close. socketBufferMessages
		// bounds those frames: an undercount would hide extra forwarding.
		var grown, read int64
		deadline := time.Now().Add(harness.EventTimeout)
		for {
			grown = usageBytesSent(t, rn, "alice") - before
			read = bytesRead(t, accept)
			if read > 0 && grown >= read && grown <= read+socketBufferMessages {
				break
			}
			if !time.Now().Before(deadline) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		// The limit forwards messagesPerSecond messages a second at the minimum
		// cost, and the bucket holds bucketSeconds of them. A write under
		// backpressure can hold the flood's last send past its duration, so the
		// bound uses the measured elapsed time plus roundingMessages, on the
		// target's final count.
		if bound := int64(elapsed.Seconds()*float64(messagesPerSecond)) + bucketSeconds*messagesPerSecond + roundingMessages; read > bound {
			t.Errorf("the target read %d bytes in %s at %d B/s, want at most the %d the minimum cost allows", read, elapsed, aliceLimit, bound)
		}
		t.Logf("usage minus target read = %d bytes", grown-read)
		if read == 0 || grown < read || grown > read+socketBufferMessages {
			t.Errorf("usage grew %d bytes, the target read %d", grown, read)
		}
	})

	t.Run("an empty message is a protocol error", func(t *testing.T) {
		leg, accept := openPair(t, "bw092empty")
		rc.c.RelayClientWrite(t, "hostA", leg, nil)
		waitProtocolClose(t, leg, "the data connection that sent an empty message")
		if got := bytesRead(t, accept); got != 0 {
			t.Errorf("the target read %d bytes of an empty message", got)
		}
		rc.c.RelayClientClose(t, "hostA", accept)
	})

	t.Run("one ping per second is answered", func(t *testing.T) {
		leg, accept := openPair(t, "bw092ping")
		// pingSpacing is one divided control-frame window plus a fixed 100 ms.
		// The window divides with the test build, but the margin does not: it
		// absorbs the host's scheduling delay between the relay answering a ping
		// and the next ping's read, and that delay does not shrink with the
		// window, so a divided margin would leave too little of it.
		const pingSpacing = time.Second/relayWaitDivisor + 100*time.Millisecond
		rc.c.RelayClientPing(t, "hostA", leg, pingSpacing, 60)
		// The last ping's pong can still be in flight when the send loop
		// returns, so wait for it within one more interval plus a margin.
		harness.Eventually(t, 5*time.Second, "the relay to answer the 60th ping", func() (bool, string) {
			pongs := rc.c.RelayClientPongs(t, "hostA", leg)
			return pongs == 60, fmt.Sprintf("the relay answered %d of 60 pings", pongs)
		})
		if rc.c.RelayClientEvents(t, "hostA", leg).Closed {
			t.Errorf("the data connection closed while one ping a second flowed")
		}
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
	})

	t.Run("a hundred pings in a second are refused", func(t *testing.T) {
		leg, accept := openPair(t, "bw092pings")
		// The hundred pings land within one divided control-frame window.
		rc.c.RelayClientPing(t, "hostA", leg, 10*time.Millisecond/relayWaitDivisor, 100)
		if pongs := rc.c.RelayClientPongs(t, "hostA", leg); pongs > 1 {
			t.Errorf("the relay answered %d pongs for 100 pings in a second, want at most 1", pongs)
		}
		waitProtocolClose(t, leg, "the data connection that sent too many pings")
		rc.c.RelayClientClose(t, "hostA", accept)
	})

	t.Run("a fragmented message is a protocol error", func(t *testing.T) {
		leg, accept := openPair(t, "bw092frag")
		rc.c.RelayClientFragment(t, "hostA", leg, [][]byte{[]byte("first "), []byte("second")})
		waitProtocolClose(t, leg, "the data connection that sent a fragmented message")
		if got := bytesRead(t, accept); got != 0 {
			t.Errorf("the target read %d bytes of a fragmented message", got)
		}
		rc.c.RelayClientClose(t, "hostA", accept)
	})

	t.Run("endless empty fragments are a protocol error", func(t *testing.T) {
		leg, accept := openPair(t, "bw092endless")
		rc.c.RelayClientFragmentsEndless(t, "hostA", leg, time.Second)
		waitProtocolClose(t, leg, "the data connection that sent endless empty fragments")
		rc.c.RelayClientClose(t, "hostA", accept)
	})
}

// pumpRelayLeg writes leg at full speed for bandwidthDrain.
func pumpRelayLeg(t *testing.T, rc *relayCluster, leg string) {
	t.Helper()
	rc.c.RelayClientPump(t, "hostA", leg, harness.RelayClientPumpSpec{Duration: bandwidthDrain})
}

// relayRecords returns a reader of the relay's connection records.
func relayRecords(t *testing.T, rn *harness.RelayNode) func() []harness.RelayConnRecord {
	return func() []harness.RelayConnRecord {
		records, _ := rn.ConnLog(t)
		return records
	}
}
