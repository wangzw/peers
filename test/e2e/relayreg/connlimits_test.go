//go:build e2e

package relayreg

import (
	"fmt"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// openRawConns opens n bare TCP connections from node to addr. In the
// self-signed topology the relay listens on every interface, so a node other
// than the relay reaches it directly and the relay sees that node's address as
// the connection's source.
func openRawConns(t *testing.T, c *harness.Cluster, node, addr string, n int) []string {
	t.Helper()
	ids := make([]string, 0, n)
	for i := 0; i < n; i++ {
		ids = append(ids, c.OpenConn(t, node, addr))
	}
	return ids
}

// waitUnauthenticated waits until the relay's status record counts n
// unauthenticated connections.
func waitUnauthenticated(t *testing.T, rn *harness.RelayNode, n int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("the relay to hold %d unauthenticated connections", n), func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Unauthenticated == n, fmt.Sprintf("unauthenticated = %d, connections = %d, evictions = %d", status.Unauthenticated, status.Connections, status.Evictions)
	})
}

// relayStatus reads the relay's status record and fails the test when it is
// missing.
func relayStatus(t *testing.T, rn *harness.RelayNode) harness.RelayStatus {
	t.Helper()
	status, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record")
	}
	return status
}

// TestREQRelay026_TotalConnections checks that a connection beyond the relay's
// total connection limit is answered that the relay is full.
func TestREQRelay026_TotalConnections(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers:   4,
		Relays:    1,
		RelayMode: harness.RelayModeSelfSigned,
		RelayConfig: map[string]string{"relay1": `relay:
  max_connections: 4
  max_unauthenticated: 4
  max_unauthenticated_per_source: 4
  handshake_timeout: 60s
`},
	})
	rn := rc.relay(t, "relay1")
	for _, node := range []string{"hostA", "hostB", "hostC", "hostD"} {
		rc.c.OpenConn(t, node, rn.Address())
	}

	// The four connections fill the total; the next one is answered relay_full
	// rather than served.
	harness.Eventually(t, harness.EventTimeout, "the relay to hold four connections", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Connections == 4, fmt.Sprintf("connections = %d", status.Connections)
	})
	leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "request", Bound: harness.EventTimeout,
		Request: &harness.RelayClientRequest{Method: "GET", Path: "/v2/info"},
	})
	requireRefused(t, "a connection beyond the total limit", leg, "relay_full", "max_connections")
	if leg.Answer.Status != 503 {
		t.Errorf("the connection beyond the total limit answered status %d, want 503", leg.Answer.Status)
	}
}

// TestREQRelay026_UnauthenticatedEviction checks that with every
// unauthenticated slot in use the relay admits a new connection by closing an
// idle connection held for at least one second, and closes the new connection
// instead when every slot's connection is younger than that.
func TestREQRelay026_UnauthenticatedEviction(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers:   4,
		Relays:    1,
		RelayMode: harness.RelayModeSelfSigned,
		Users:     map[string][]string{"relay1": {"u"}},
		RelayConfig: map[string]string{"relay1": `relay:
  max_connections: 16
  max_unauthenticated: 4
  max_unauthenticated_per_source: 4
  handshake_timeout: 60s
`},
	})
	rn := rc.relay(t, "relay1")
	waitRelayAdopted(t, rn, 1, 1)
	key := rc.key(t, "relay1", "u")

	// One idle connection from each of four sources fills every slot. Record the
	// ids so the eviction order and the kept connection can be checked.
	original := map[string]string{}
	for _, node := range []string{"hostA", "hostB", "hostC", "hostD"} {
		original[node] = rc.c.OpenConn(t, node, rn.Address())
	}
	first := original["hostA"]

	// A further connection made while every held connection is younger than
	// one second is closed or takes the last free slot, never evicting one. The
	// status record is sampled on a timer, so wait for one written after the
	// fifth connection arrived: a record written before it shows the four held
	// connections and no eviction whatever the decision was.
	rc.c.OpenConn(t, "hostA", rn.Address())
	fifthAt := time.Now()
	harness.Eventually(t, 5*time.Second, "a status record written after the fifth connection", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		if !status.UpdatedAt.After(fifthAt) {
			return false, fmt.Sprintf("the record was written at %s, before the fifth connection at %s", status.UpdatedAt, fifthAt)
		}
		return status.Unauthenticated == 4, fmt.Sprintf("unauthenticated = %d, connections = %d", status.Unauthenticated, status.Connections)
	})
	status := relayStatus(t, rn)
	if status.Evictions != 0 {
		t.Errorf("the relay evicted %d connections to admit one younger than a second, want none", status.Evictions)
	}

	// A sixth connection, with the held ones now a second old, evicts the
	// earliest idle connection, the one hostA opened first, and keeps the newest.
	time.Sleep(1200 * time.Millisecond)
	sixth := rc.c.OpenConn(t, "hostA", rn.Address())
	harness.Eventually(t, harness.EventTimeout, "the relay to evict an idle connection", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Evictions >= 1 && status.Unauthenticated == 4, fmt.Sprintf("evictions = %d, unauthenticated = %d", status.Evictions, status.Unauthenticated)
	})
	if !rc.c.ConnClosed(t, "hostA", first) {
		t.Errorf("the relay kept the earliest idle connection %s, want the oldest evicted", first)
	}
	if rc.c.ConnClosed(t, "hostA", sixth) {
		t.Errorf("the relay closed the sixth connection instead of the oldest idle one")
	}

	// With the idle connections holding every original slot, a Broker
	// registers and a dialer is joined; the room made for them comes from
	// evicting idle connections. The evicted ones are among the four original
	// connections, and the sixth connection stays.
	for _, node := range []string{"hostA", "hostB"} {
		setRelayEntry(t, rc.broker(t, node), rn.Entry("home", key, node == "hostA"))
	}
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
	dialer := rc.peer(t, "hostB", "evict26b")
	target := rc.peer(t, "hostA", "evict26a")
	if failure := connectThroughRelay(t, rc.c, dialer, target, rn); failure != "" {
		t.Errorf("the dialer was not joined after the relay evicted idle connections: %s", failure)
	}
	harness.Eventually(t, harness.EventTimeout, "the relay to count the evictions that made room", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Evictions >= 2, fmt.Sprintf("evictions = %d", status.Evictions)
	})
	if rc.c.ConnClosed(t, "hostA", sixth) {
		t.Errorf("the sixth connection was closed to make room for the Broker, want an original idle connection evicted")
	}
	aliveOriginals := 0
	for node, id := range original {
		if !rc.c.ConnClosed(t, node, id) {
			aliveOriginals++
		}
	}
	if aliveOriginals > 2 {
		t.Errorf("%d of the four original idle connections are still alive, want the Broker's room taken from them", aliveOriginals)
	}
}

// TestREQRelay026_UnauthenticatedPerSource checks that a source above its
// unauthenticated connection limit has its next connection closed while
// another source connects.
func TestREQRelay026_UnauthenticatedPerSource(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers:   2,
		Relays:    1,
		RelayMode: harness.RelayModeSelfSigned,
		RelayConfig: map[string]string{"relay1": `relay:
  max_connections: 16
  max_unauthenticated: 8
  max_unauthenticated_per_source: 2
  handshake_timeout: 60s
`},
	})
	rn := rc.relay(t, "relay1")
	openRawConns(t, rc.c, "hostA", rn.Address(), 2)
	waitUnauthenticated(t, rn, 2)

	// hostA's third connection is closed at once, without taking a slot or
	// evicting anything.
	rc.c.OpenConn(t, "hostA", rn.Address())
	time.Sleep(500 * time.Millisecond)
	status := relayStatus(t, rn)
	if status.Unauthenticated != 2 {
		t.Errorf("hostA's third connection took a slot: %d unauthenticated connections, want 2", status.Unauthenticated)
	}
	if status.Evictions != 0 {
		t.Errorf("the relay evicted %d connections for one source's third connection, want none", status.Evictions)
	}

	// Another source still connects.
	rc.c.OpenConn(t, "hostB", rn.Address())
	waitUnauthenticated(t, rn, 3)
}

// TestREQRelay088_DeadlinesShortenUnderPressure checks that the time an
// unauthenticated connection has to send its first complete request shrinks
// linearly with the occupied slots, down to one fifth of the handshake timeout
// when every slot is in use.
func TestREQRelay088_DeadlinesShortenUnderPressure(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers:   2,
		Relays:    1,
		RelayMode: harness.RelayModeSelfSigned,
		RelayConfig: map[string]string{"relay1": `relay:
  max_connections: 256
  max_unauthenticated: 100
  max_unauthenticated_per_source: 100
  handshake_timeout: 10s
`},
	})
	rn := rc.relay(t, "relay1")
	waitUnauthenticated(t, rn, 0)

	// With 40 slots in use, a further idle connection keeps the full ten
	// seconds.
	openRawConns(t, rc.c, rn.Node(), rn.Address(), 40)
	waitUnauthenticated(t, rn, 40)
	opened := time.Now()
	rc.c.OpenConn(t, rn.Node(), rn.Address())
	harness.Eventually(t, harness.EventTimeout, "the connections to reach their deadline", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Unauthenticated == 0, fmt.Sprintf("unauthenticated = %d", status.Unauthenticated)
	})
	if elapsed := time.Since(opened); elapsed < 9*time.Second || elapsed > 13*time.Second {
		t.Errorf("the idle connections closed after %s, want about 10s at 41 of 100 slots", elapsed)
	}

	// With every slot in use, every idle connection is closed within two
	// seconds of the moment the slots fill.
	for i := 0; i < 100; i++ {
		rc.c.OpenConn(t, rn.Node(), rn.Address())
	}
	harness.Eventually(t, harness.EventTimeout, "every slot to fill", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Unauthenticated == 100, fmt.Sprintf("unauthenticated = %d", status.Unauthenticated)
	})
	filled := time.Now()
	harness.Eventually(t, harness.EventTimeout, "the full relay to close its idle connections", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Unauthenticated == 0, fmt.Sprintf("unauthenticated = %d", status.Unauthenticated)
	})
	if elapsed := time.Since(filled); elapsed > 4*time.Second {
		t.Errorf("the idle connections of a full relay closed %s after the slots filled, want within 2s (4s with the status record's lag)", elapsed)
	}
}

// TestREQRelay089_TrustedGatewaySource checks that a relay takes a connection's
// source from the forwarding header only when the connection comes from a
// trusted gateway, counting a gateway's clients apart while it is trusted and
// as one source once it is not.
func TestREQRelay089_TrustedGatewaySource(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"u"}},
		RelaySpec: map[string]harness.RelayNodeSpec{
			"relay1": {Env: relayTimeFactorEnv()},
		},
		RelayConfig: map[string]string{"relay1": `relay:
  max_connections: 2048
  max_unauthenticated: 64
  max_unauthenticated_per_source: 2
`},
	})
	rn := rc.relay(t, "relay1")
	waitRelayAdopted(t, rn, 1, 1)
	keyA := "" // an unknown credential; the connection closes and is summarized

	// The test gateway is trusted by the topology, so the relay counts hostA
	// and hostB as two sources from the forwarding header the gateway writes.
	for _, node := range []string{"hostA", "hostB"} {
		leg := rc.c.RelayClientOpen(t, node, harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "request", APIKey: keyA, Bound: harness.EventTimeout,
			Request: &harness.RelayClientRequest{Method: "GET", Path: "/v2/me"},
		})
		if leg.Answer.Kind != "refused" || leg.Answer.Reason != "key_missing" {
			t.Fatalf("a request without a key answered %q (%s), want refused key_missing", leg.Answer.Kind, leg.Answer.Reason)
		}
	}
	waitForwardedSources(t, rn, []string{rc.c.Addr("hostA", "net"), rc.c.Addr("hostB", "net")})

	// Remove the gateway from the trusted list: an empty list replaces the
	// topology's base entry. Its clients now count as one source, and the
	// forwarding header is reported as untrusted.
	rn.WriteConfig(t, `relay:
  trusted_gateways: []
  max_unauthenticated: 64
  max_unauthenticated_per_source: 2
`)
	rn.Restart(t)
	waitRelayServing(t, rn)
	for _, node := range []string{"hostA", "hostB"} {
		rc.c.RelayClientOpen(t, node, harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "request", Bound: harness.EventTimeout,
			Request: &harness.RelayClientRequest{Method: "GET", Path: "/v2/me"},
		})
	}
	harness.Eventually(t, harness.EventTimeout, "the untrusted forwarding warning", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		var codes []string
		for _, warning := range status.Warnings {
			codes = append(codes, warning.Code)
		}
		return contains(codes, "untrusted_forwarding"), fmt.Sprintf("warnings = %v", codes)
	})
	// All the gateway's clients now share the gateway's peer address as their
	// source, so one source may hold only the two unauthenticated connections
	// its limit allows.
	rc.c.OpenConn(t, rn.Node(), "127.0.0.1:17444")
	rc.c.OpenConn(t, rn.Node(), "127.0.0.1:17444")
	waitUnauthenticated(t, rn, 2)
	rc.c.OpenConn(t, rn.Node(), "127.0.0.1:17444")
	time.Sleep(500 * time.Millisecond)
	if status := relayStatus(t, rn); status.Unauthenticated != 2 {
		t.Errorf("the untrusted gateway's clients held %d unauthenticated connections, want 2: they count as one source", status.Unauthenticated)
	}
	waitForwardedSources(t, rn, []string{"127.0.0.1"})
}

// waitForwardedSources waits until a summary of unauthenticated connections
// reports each of the given sources. The summaries follow the divided
// per-minute task period, so the bound is one divided minute plus the
// event-timeout margin.
func waitForwardedSources(t *testing.T, rn *harness.RelayNode, sources []string) {
	t.Helper()
	harness.Eventually(t, time.Minute/relayWaitDivisor+harness.EventTimeout, "the relay to summarize the clients' sources", func() (bool, string) {
		_, summaries := rn.ConnLog(t)
		found := map[string]bool{}
		for _, summary := range summaries {
			for _, source := range sources {
				if summary.Source == source && summary.Count > 0 {
					found[source] = true
				}
			}
		}
		return len(found) == len(sources), fmt.Sprintf("sources found: %v of %v", found, sources)
	})
}
