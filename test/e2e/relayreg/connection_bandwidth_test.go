//go:build e2e

package relayreg

import (
	"fmt"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// linkBandwidthConfigured is limits.link_connection_bandwidth in the cluster
	// whose per-link rate is configured, 256 KiB/s.
	linkBandwidthConfigured = 262144
	// linkBandwidthOverride is the per-user link_connection_bandwidth override for
	// carol and dave, 512 KiB/s.
	linkBandwidthOverride = 524288
	// linkBandwidthDefault is limits.link_connection_bandwidth when the file does
	// not set it, 1 MiB/s.
	linkBandwidthDefault = 1048576
	// linkUserBandwidth is limits.bandwidth, 4 MiB/s, well above any per-link
	// rate here so the user's bucket does not bind first.
	linkUserBandwidth = 4194304
	// linkRelayBandwidth is relay.bandwidth, 1 GiB/s, so the relay-wide bucket
	// does not bind.
	linkRelayBandwidth = 1073741824
	// linkFrameSize is one message's payload, the relay's frame buffer size.
	linkFrameSize = 32 << 10
	// linkTransferSeconds is how many seconds of the per-link rate each transfer
	// costs. The extra seconds leave the one-second bucket's initial burst a
	// small share, so the measured average tracks the rate.
	linkTransferSeconds = 8
)

// TestREQRelay133_LinkConnectionBandwidth checks REQ-relay-133: a relay limits
// each relayed link's directions to limits.link_connection_bandwidth, 256 KiB/s
// configured here, each way and with the link open; a per-user override of
// 512 KiB/s raises it; and without the key the value is 1 MiB/s.
func TestREQRelay133_LinkConnectionBandwidth(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob", "carol", "dave"}},
		RelayConfig: map[string]string{"relay1": fmt.Sprintf(`relay:
  bandwidth: %d
limits:
  bandwidth: %d
  link_connection_bandwidth: %d
user_limits:
  carol:
    link_connection_bandwidth: %d
  dave:
    link_connection_bandwidth: %d
`, linkRelayBandwidth, linkUserBandwidth, linkBandwidthConfigured, linkBandwidthOverride, linkBandwidthOverride)},
	})
	rn := rc.relay(t, "relay1")

	t.Run("256 KiB/s each way", func(t *testing.T) {
		leg, accept := openLinkPair(t, rc, rn, "bw133conf", rc.key(t, "relay1", "alice"), rc.key(t, "relay1", "bob"))
		total := int64(linkTransferSeconds) * linkBandwidthConfigured
		// The dialer's direction.
		checkLinkAtMost(t, total, measureLinkTransfer(t, rc, leg, accept, total), linkBandwidthConfigured)
		// The target's direction, which has its own bucket.
		checkLinkAtMost(t, total, measureLinkTransfer(t, rc, accept, leg, total), linkBandwidthConfigured)
		checkLinkOpen(t, rc, leg, accept)
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
	})

	t.Run("per-user override 512 KiB/s", func(t *testing.T) {
		leg, accept := openLinkPair(t, rc, rn, "bw133over", rc.key(t, "relay1", "carol"), rc.key(t, "relay1", "dave"))
		total := int64(linkTransferSeconds) * linkBandwidthOverride
		elapsed := measureLinkTransfer(t, rc, leg, accept, total)
		checkLinkAtMost(t, total, elapsed, linkBandwidthOverride)
		// A direction held to the 256 KiB/s limits value would deliver at most
		// this; the override delivered more, so it raised the limit.
		if bound := linkBandwidthConfigured*int64(elapsed+2*time.Second)/int64(time.Second) + 64<<10; total <= bound {
			t.Errorf("the overridden link forwarded %d bytes in %s, no more than the %d the 256 KiB/s value would allow: the per-user override did not raise its limit",
				total, elapsed, bound)
		}
		checkLinkOpen(t, rc, leg, accept)
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
	})

	t.Run("default 1 MiB/s", func(t *testing.T) {
		// A relay whose file does not set limits.link_connection_bandwidth.
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"alice", "bob"}},
			RelayConfig: map[string]string{"relay1": fmt.Sprintf(`relay:
  bandwidth: %d
limits:
  bandwidth: %d
`, linkRelayBandwidth, linkUserBandwidth)},
		})
		rn := rc.relay(t, "relay1")
		leg, accept := openLinkPair(t, rc, rn, "bw133def", rc.key(t, "relay1", "alice"), rc.key(t, "relay1", "bob"))
		total := int64(linkTransferSeconds) * linkBandwidthDefault
		elapsed := measureLinkTransfer(t, rc, leg, accept, total)
		checkLinkAtMost(t, total, elapsed, linkBandwidthDefault)
		// A direction held to the file transfer's 512 KiB/s default would deliver
		// at most this; the link default of 1 MiB/s delivered more.
		if bound := linkBandwidthOverride*int64(elapsed+2*time.Second)/int64(time.Second) + 64<<10; total <= bound {
			t.Errorf("the unconfigured link forwarded %d bytes in %s, no more than the %d a 512 KiB/s default would allow",
				total, elapsed, bound)
		}
		checkLinkOpen(t, rc, leg, accept)
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
	})
}

// openLinkPair opens a relayed link from dialerKey to a target of targetKey and
// returns the dialer's leg and the target's leg.
func openLinkPair(t *testing.T, rc *relayCluster, rn *harness.RelayNode, name, dialerKey, targetKey string) (string, string) {
	t.Helper()
	id, reg := openDataplaneTarget(t, rc.c, "hostA", rn, name, targetKey, true)
	leg := openDataplaneDial(t, rc.c, "hostA", rn, dialerKey, id, false)
	if leg.Answer.Kind != "joined" {
		t.Fatalf("the dial answered %q (%s), want joined", leg.Answer.Kind, leg.Answer.Reason)
	}
	return leg.Leg, waitDialAccept(t, rc.c, "hostA", reg.Leg)
}

// measureLinkTransfer sends total bytes on sendLeg, waits until readLeg read
// them, and returns how long that took.
func measureLinkTransfer(t *testing.T, rc *relayCluster, sendLeg, readLeg string, total int64) time.Duration {
	t.Helper()
	start := time.Now()
	if written := rc.c.RelayClientSend(t, "hostA", sendLeg, total, linkFrameSize); written != total {
		t.Fatalf("sent %d of %d bytes", written, total)
	}
	harness.Eventually(t, harness.EventTimeout, "the other side to read the whole transfer", func() (bool, string) {
		if got := rc.c.RelayClientStats(t, "hostA", readLeg).BytesRead; got < total {
			return false, fmt.Sprintf("read %d of %d bytes", got, total)
		}
		return true, ""
	})
	return time.Since(start)
}

// checkLinkAtMost checks that total bytes did not cross the link faster than
// limit allows: limit times the elapsed time plus two seconds for the bucket
// and two buffered 32 KiB messages.
func checkLinkAtMost(t *testing.T, total int64, elapsed time.Duration, limit int64) {
	t.Helper()
	if bound := limit*int64(elapsed+2*time.Second)/int64(time.Second) + 64<<10; total > bound {
		t.Errorf("the link forwarded %d bytes in %s, more than the %d its %d B/s limit allows", total, elapsed, bound, limit)
	}
}

// checkLinkOpen checks that neither leg of a relayed link closed.
func checkLinkOpen(t *testing.T, rc *relayCluster, legs ...string) {
	t.Helper()
	for _, leg := range legs {
		if rc.c.RelayClientEvents(t, "hostA", leg).Closed {
			t.Errorf("a leg of the relayed link closed during the bandwidth measurement")
		}
	}
}
