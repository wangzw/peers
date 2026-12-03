//go:build e2e

package e2e

import (
	"net"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
)

// relayTopologyBound is the dial bound for the reachability checks; a reachable
// port answers at once, so it only bounds a probe that never answers.
const relayTopologyBound = harness.EventTimeout

// TestInfraRelayTopology starts the largest relay topology and checks that
// every node agent answers, that every Broker node reaches every relay node by
// its address on net and by its service name, and that the Broker nodes reach
// each other.
func TestInfraRelayTopology(t *testing.T) {
	t.Parallel()
	// Up returns only once every node agent answers.
	c := harness.Up(t, harness.TopoRelay(4, 2))

	brokers := []string{"hostA", "hostB", "hostC", "hostD"}
	relays := []string{"relay1", "relay2"}
	for _, node := range append(append([]string(nil), brokers...), relays...) {
		c.HoldPort(t, node, ":17444")
	}

	for _, broker := range brokers {
		for _, relay := range relays {
			byAddr := net.JoinHostPort(c.Addr(relay, "net"), "17444")
			if !c.TCPReachable(t, broker, byAddr, relayTopologyBound) {
				t.Fatalf("%s cannot reach %s at %s", broker, relay, byAddr)
			}
			byName := net.JoinHostPort(relay, "17444")
			if !c.TCPReachable(t, broker, byName, relayTopologyBound) {
				t.Fatalf("%s cannot reach %s by its service name %q", broker, relay, byName)
			}
		}
	}

	for i, from := range brokers {
		for _, to := range brokers[i+1:] {
			if !c.TCPReachable(t, from, net.JoinHostPort(c.Addr(to, "net"), "17444"), relayTopologyBound) {
				t.Fatalf("%s cannot reach %s", from, to)
			}
			if !c.TCPReachable(t, to, net.JoinHostPort(c.Addr(from, "net"), "17444"), relayTopologyBound) {
				t.Fatalf("%s cannot reach %s", to, from)
			}
		}
	}
}
