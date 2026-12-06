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

// TestREQRelay066_BandwidthThrottlesAndStaysOpen checks the three acceptance
// cases of REQ-relay-066 through the relay's throttled-connection record and the
// open connection: the target user's limit below the dialer's slows the
// connection, the dialer's limit below the target's slows it, and a second
// connection of the target's user using its whole bandwidth slows this one
// though the dialer is below its limit. The rate the lower limit implies is
// asserted by the relay's TestSpliceBandwidthTargetLower,
// TestSpliceBandwidthDialerLower and TestSpliceBandwidthSharedTarget.
func TestREQRelay066_BandwidthThrottlesAndStaysOpen(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob", "carol", "dave", "erin"}},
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
		// Another connection of bob's uses his whole bandwidth.
		drain, drainAccept := openPair(t, "bwDrainTarget", rc.key(t, "relay1", "bob"), rc.key(t, "relay1", "bob"))
		rc.c.RelayClientPump(t, "hostA", drain, harness.RelayClientPumpSpec{Duration: bandwidthDrain})

		// The dialer is erin, below her own limit; the target is bob, whose
		// bandwidth the drain connection already uses.
		leg, accept := openPair(t, "bwSharedTarget", rc.key(t, "relay1", "erin"), rc.key(t, "relay1", "bob"))
		pumpRelayLeg(t, rc, leg)
		if events := rc.c.RelayClientEvents(t, "hostA", leg); events.Closed {
			t.Errorf("the connection slowed by the target user's shared bandwidth closed")
		}
		if events := rc.c.RelayClientEvents(t, "hostA", drain); events.Closed {
			t.Errorf("the connection using the target user's bandwidth closed")
		}
		// Closing the accept legs ends the copies at once, so the record is
		// written without draining the slow connection's buffered data.
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
		rc.c.RelayClientClose(t, "hostA", drainAccept)
		rc.c.RelayClientClose(t, "hostA", drain)
		// The user's bucket is shared by its connections, which relayserver's
		// TestLedgerBandwidthSumsWaits and TestLedgerBandwidthFullThenEmpty hold.
		harness.WaitRelayThrottledRecord(t, harness.EventTimeout, "erin", "bob", relayRecords(t, rn))
	})
}

// TestREQRelay066_LongWaitKeepsConnection checks that one 32 KiB message at a
// relay user's 512 bytes per second is forwarded in full after about 64 seconds
// and that the connection stays open through the wait.
func TestREQRelay066_LongWaitKeepsConnection(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob"}},
		RelayConfig: map[string]string{"relay1": `relay:
  bandwidth: 1073741824
user_limits:
  alice:
    bandwidth: 512
  bob:
    bandwidth: 1073741824
`},
	})
	rn := rc.relay(t, "relay1")
	id, reg := openDataplaneTarget(t, rc.c, "hostA", rn, "bw066long", rc.key(t, "relay1", "bob"), true)
	leg := openDataplaneDial(t, rc.c, "hostA", rn, rc.key(t, "relay1", "alice"), id, false)
	if leg.Answer.Kind != "joined" {
		t.Fatalf("the dial answered %q (%s), want joined", leg.Answer.Kind, leg.Answer.Reason)
	}
	accept := waitDialAccept(t, rc.c, "hostA", reg.Leg)
	payload := make([]byte, 32<<10)
	started := time.Now()
	rc.c.RelayClientWrite(t, "hostA", leg.Leg, payload)
	harness.Eventually(t, 3*time.Minute, "the target to read the 32 KiB message", func() (bool, string) {
		stats := rc.c.RelayClientStats(t, "hostA", accept)
		return stats.BytesRead >= int64(len(payload)), fmt.Sprintf("the target read %d of %d bytes", stats.BytesRead, len(payload))
	})
	elapsed := time.Since(started)
	if elapsed < 55*time.Second || elapsed > 100*time.Second {
		t.Errorf("the 32 KiB message at 512 bytes per second took %s, want about 64 seconds", elapsed)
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
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob"}},
		RelayConfig: map[string]string{"relay1": `relay:
  bandwidth: 1073741824
user_limits:
  alice:
    bandwidth: 65536
  bob:
    bandwidth: 1073741824
`},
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
		before := userUsage(t, rn, "alice")
		leg, accept := openPair(t, "bw092one")
		rc.c.RelayClientFlood(t, "hostA", leg, 1, 10*time.Second)
		after := waitUsageBytesGrew(t, rn, "alice", before.BytesSent)
		if grown := after.BytesSent - before.BytesSent; grown > 1408 {
			t.Errorf("alice sent %d payload bytes in ten seconds at 64 KiB/s, want at most 1408", grown)
		}
		if bytesRead(t, accept) == 0 {
			t.Errorf("the target read no message")
		}
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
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
		// A little over a second apart keeps each ping outside the one the
		// relay answered before it.
		rc.c.RelayClientPing(t, "hostA", leg, 1100*time.Millisecond, 60)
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
		rc.c.RelayClientPing(t, "hostA", leg, 10*time.Millisecond, 100)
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
