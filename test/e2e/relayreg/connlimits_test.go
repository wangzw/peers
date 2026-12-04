//go:build e2e

package relayreg

import (
	"testing"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay026_TotalConnections checks that a new connection is refused once
// the relay's total connection limit is reached.
func TestREQRelay026_TotalConnections(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		RelayConfig: map[string]string{"relay1": `relay:
  max_connections: 2
  handshake_timeout: 30s
`},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")
	rc.c.OpenConn(t, "hostA", rn.Address())
	rc.c.OpenConn(t, "hostA", rn.Address())

	probe := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: "connlimit", Timeout: harness.EventTimeout,
	})
	if probe.Answer != relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE.String() {
		t.Errorf("a connection beyond the total limit answered %q, want %q", probe.Answer, relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE)
	}
}

// TestREQRelay026_UnauthenticatedPerSource checks that one source over its
// unauthenticated connection limit is refused while another source connects.
func TestREQRelay026_UnauthenticatedPerSource(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		RelayConfig: map[string]string{"relay1": `relay:
  max_connections: 100
  max_unauthenticated_per_source: 2
  handshake_timeout: 30s
`},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")
	rc.c.OpenConn(t, "hostA", rn.Address())
	rc.c.OpenConn(t, "hostA", rn.Address())

	blocked := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: "connlimit", Timeout: harness.EventTimeout,
	})
	if blocked.HandshakeErr == "" {
		t.Errorf("a third unauthenticated connection from one source completed the handshake")
	}

	other := rc.c.ProbeRelay(t, "hostB", harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: "connlimit", Timeout: harness.EventTimeout,
	})
	if other.HandshakeErr != "" {
		t.Errorf("a connection from another source failed the handshake: %s", other.HandshakeErr)
	}
}
