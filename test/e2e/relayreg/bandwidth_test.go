//go:build e2e

package relayreg

import (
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

	t.Run("target lower", func(t *testing.T) {
		target, targetReg := openScriptedRegisteredLeg(t, rc.c, "hostA", rn, "bwTargetLower", rc.key(t, "relay1", "bob"))
		leg := openScriptedDial(t, rc.c, "hostA", rn, rc.key(t, "relay1", "alice"), target)
		accept := joinAcceptLeg(t, rc.c, "hostA", targetReg.Leg)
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
		target, targetReg := openScriptedRegisteredLeg(t, rc.c, "hostA", rn, "bwDialerLower", rc.key(t, "relay1", "dave"))
		leg := openScriptedDial(t, rc.c, "hostA", rn, rc.key(t, "relay1", "carol"), target)
		accept := joinAcceptLeg(t, rc.c, "hostA", targetReg.Leg)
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
		drainTarget := openScriptedRegistered(t, rc.c, "hostA", rn, "bwDrainTarget", rc.key(t, "relay1", "bob"))
		drain := openScriptedDial(t, rc.c, "hostA", rn, rc.key(t, "relay1", "bob"), drainTarget)
		rc.c.RelayClientPump(t, "hostA", drain, harness.RelayClientPumpSpec{Duration: bandwidthDrain})

		// The dialer is erin, below her own limit; the target is bob, whose
		// bandwidth the drain connection already uses.
		target, targetReg := openScriptedRegisteredLeg(t, rc.c, "hostA", rn, "bwSharedTarget", rc.key(t, "relay1", "bob"))
		leg := openScriptedDial(t, rc.c, "hostA", rn, rc.key(t, "relay1", "erin"), target)
		accept := joinAcceptLeg(t, rc.c, "hostA", targetReg.Leg)
		pumpRelayLeg(t, rc, leg)
		if events := rc.c.RelayClientEvents(t, "hostA", leg); events.Closed {
			t.Errorf("the connection slowed by the target user's shared bandwidth closed")
		}
		if events := rc.c.RelayClientEvents(t, "hostA", drain); events.Closed {
			t.Errorf("the connection using the target user's bandwidth closed")
		}
		// Closing the accept leg ends the copy at once, so the record is
		// written without draining the slow connection's buffered data.
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
		rc.c.RelayClientClose(t, "hostA", drain)
		// The record shows the erin/bob connection was throttled; that the
		// shared bucket, not the dialer's own limit, is what slows it is
		// checked by TestSpliceBandwidthSharedTarget.
		harness.WaitRelayThrottledRecord(t, harness.EventTimeout, "erin", "bob", relayRecords(t, rn))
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
