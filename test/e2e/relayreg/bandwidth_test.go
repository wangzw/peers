//go:build e2e

package relayreg

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// bandwidthDrain is how long each connection writes at full speed; at the
// limits below it leaves far more queued than the relay can drain inside the
// status writer's one-second period, so the throttled count stays up.
const bandwidthDrain = 2 * time.Second

// TestREQRelay066_BandwidthThrottlesAndStaysOpen checks the three acceptance
// cases of REQ-relay-066 through the relay's throttled-connection count and the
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
		pumpAndWaitThrottled(t, rc.c, rn, leg)
		if events := rc.c.RelayClientEvents(t, "hostA", leg); events.Closed {
			t.Errorf("the connection throttled to the target user's limit closed")
		}
		// Closing the accept leg ends the copy at once, so the record is
		// written without draining the slow connection's buffered data.
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
		waitRelayRecordThrottled(t, rn, "alice", "bob")
	})

	t.Run("dialer lower", func(t *testing.T) {
		target, targetReg := openScriptedRegisteredLeg(t, rc.c, "hostA", rn, "bwDialerLower", rc.key(t, "relay1", "dave"))
		leg := openScriptedDial(t, rc.c, "hostA", rn, rc.key(t, "relay1", "carol"), target)
		accept := joinAcceptLeg(t, rc.c, "hostA", targetReg.Leg)
		pumpAndWaitThrottled(t, rc.c, rn, leg)
		if events := rc.c.RelayClientEvents(t, "hostA", leg); events.Closed {
			t.Errorf("the connection throttled to the dialer user's limit closed")
		}
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
		waitRelayRecordThrottled(t, rn, "carol", "dave")
	})

	t.Run("shared target bucket", func(t *testing.T) {
		// Another connection of bob's uses his whole bandwidth.
		drainTarget := openScriptedRegistered(t, rc.c, "hostA", rn, "bwDrainTarget", rc.key(t, "relay1", "bob"))
		drain := openScriptedDial(t, rc.c, "hostA", rn, rc.key(t, "relay1", "bob"), drainTarget)
		rc.c.RelayClientPump(t, "hostA", drain, harness.RelayClientPumpSpec{Duration: bandwidthDrain})

		// The dialer is erin, below her own limit; the target is bob, whose
		// bandwidth the drain connection already uses.
		target := openScriptedRegistered(t, rc.c, "hostA", rn, "bwSharedTarget", rc.key(t, "relay1", "bob"))
		leg := openScriptedDial(t, rc.c, "hostA", rn, rc.key(t, "relay1", "erin"), target)
		pumpAndWaitThrottled(t, rc.c, rn, leg)
		if events := rc.c.RelayClientEvents(t, "hostA", leg); events.Closed {
			t.Errorf("the connection slowed by the target user's shared bandwidth closed")
		}
		if events := rc.c.RelayClientEvents(t, "hostA", drain); events.Closed {
			t.Errorf("the connection using the target user's bandwidth closed")
		}
		// The throttled count is relay-wide, so it cannot attribute the wait to
		// this connection; TestSpliceBandwidthSharedTarget checks that the shared
		// bucket, not the dialer's own limit, is what slows it.
		rc.c.RelayClientClose(t, "hostA", leg)
		rc.c.RelayClientClose(t, "hostA", drain)
	})
}

// pumpAndWaitThrottled writes leg at full speed on hostA and waits until the
// relay counts a relayed connection waiting for bandwidth.
func pumpAndWaitThrottled(t *testing.T, c *harness.Cluster, rn *harness.RelayNode, leg string) {
	t.Helper()
	c.RelayClientPump(t, "hostA", leg, harness.RelayClientPumpSpec{Duration: bandwidthDrain})
	harness.Eventually(t, harness.EventTimeout, "the relay to report a throttled connection", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.ThrottledConnections > 0, fmt.Sprintf("throttled connections = %d", status.ThrottledConnections)
	})
}

// waitRelayRecordThrottled waits until the relay's connection log holds a
// relayed record for the dialer user and target user with a non-zero throttled
// time.
func waitRelayRecordThrottled(t *testing.T, rn *harness.RelayNode, dialerUser, targetUser string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "a relayed record with throttled time", func() (bool, string) {
		records, _ := rn.ConnLog(t)
		var seen []string
		for _, record := range records {
			if record.Kind != "relayed" {
				continue
			}
			seen = append(seen, strings.Join([]string{record.User, record.PeerUser}, "/"))
			if record.User == dialerUser && record.PeerUser == targetUser && record.Throttled > 0 {
				return true, ""
			}
		}
		return false, "relayed records are " + strings.Join(seen, ", ")
	})
}
