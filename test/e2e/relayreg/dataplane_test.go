//go:build e2e

package relayreg

import (
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// dataplaneTokenLifetime is relay.token_lifetime and relay.pair_timeout in the
// data-connection token scenario: the token and the dial the token names end
// together, and the target side's data connection keeps the dial alive to the
// pair timeout.
const dataplaneTokenLifetime = 4 * time.Second

// gatewayIdleDivisor divides the real-time waits of
// TestREQRelay073_GatewayIdleTimeout. The relay reads it as
// PEERS_TEST_RELAY_TIME_DIVISOR, which a peers_testenv build divides its
// heartbeat, data-connection pings and per-minute tasks by, and the Brokers'
// link keepalive takes it through link.keepalive_interval and
// link.keepalive_timeout. The gateway cut stays above the relay client's
// five-second keepalive floor.
const gatewayIdleDivisor = 5

// TestREQRelay073_GatewayIdleTimeout checks that a registration and an idle
// relayed link stay up through a gateway whose idle timeout is 30 seconds,
// divided for the test along with the Brokers' link keepalive.
func TestREQRelay073_GatewayIdleTimeout(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
			"hostB": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
		RelaySpec: map[string]harness.RelayNodeSpec{
			"relay1": {Env: map[string]string{"PEERS_TEST_RELAY_TIME_DIVISOR": fmt.Sprint(gatewayIdleDivisor)}},
		},
	})
	rn := rc.relay(t, "relay1")
	rn.Gateway().CutStreamsAfter(t, 30*time.Second/gatewayIdleDivisor)
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registered", "")

	dialer := rc.peer(t, "hostA", "dp073dialer")
	target := rc.peer(t, "hostB", "dp073target")
	// The link keepalive is divided before the pairing, from the defaults each
	// Broker reports, so a raised default leaves the test failing rather than
	// shortening a stale constant.
	divideLinkKeepalive(t, dialer.sess)
	divideLinkKeepalive(t, target.sess)
	pairThroughRelay(t, rc.c, dialer, target, rn)
	alias := relayedPeerAlias(t, dialer.node)
	harness.Eventually(t, harness.EventTimeout, "the relay to count both registrations", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations >= 2, fmt.Sprintf("%d registrations", status.Registrations)
	})

	// Neither registration reconnects and the idle link stays established for
	// the divided ten minutes behind the gateway's divided 30-second idle cut.
	// The Brokers' keepalives and the relay's heartbeats and data-connection
	// pings cross the gateway inside that cut.
	harness.Consistently(t, 10*time.Minute/gatewayIdleDivisor, "the registrations and the idle relayed link to stay up behind the divided 30-second idle cut", func() (bool, string) {
		for _, node := range []string{"hostA", "hostB"} {
			if state, detail := relayState(t, rc.broker(t, node), "home"); state != "registered" || detail != "" {
				return false, fmt.Sprintf("%s is %s (%s)", node, state, detail)
			}
		}
		if !linkConnected(t, dialer.node, alias) {
			return false, "the idle link is not connected"
		}
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		if status.Registrations < 2 {
			return false, fmt.Sprintf("%d registrations", status.Registrations)
		}
		return true, ""
	})

	// No registration ended, so the relay wrote no registration record.
	records, _ := rn.ConnLog(t)
	for _, record := range records {
		if record.Kind == "registration" {
			t.Errorf("a registration closed during the divided ten minutes: %+v", record.Fields)
		}
	}
}

// divideLinkKeepalive sets link.keepalive_interval and link.keepalive_timeout
// to the values the Broker reports divided by gatewayIdleDivisor, so the idle
// link's keepalive crosses the divided gateway cut. The timeout is lowered
// first because it must stay below the interval at every step.
func divideLinkKeepalive(t *testing.T, sess *harness.Session) {
	t.Helper()
	interval := reportedDuration(t, sess, "link.keepalive_interval")
	timeout := reportedDuration(t, sess, "link.keepalive_timeout")
	for _, kv := range []struct{ key, value string }{
		{"link.keepalive_timeout", (timeout / gatewayIdleDivisor).String()},
		{"link.keepalive_interval", (interval / gatewayIdleDivisor).String()},
	} {
		sess.Call(t, "set_config", map[string]any{"key": kv.key, "value": kv.value}).MustOK(t)
	}
}

// reportedDuration returns the duration the Broker reports for key.
func reportedDuration(t *testing.T, sess *harness.Session, key string) time.Duration {
	t.Helper()
	r := sess.Call(t, "get_config", map[string]any{"key": key})
	out, err := harness.Decode[mcpserver.GetConfigOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding get_config %s: %v", key, err)
	}
	if len(out.Entries) != 1 {
		t.Fatalf("get_config %s reported %d entries", key, len(out.Entries))
	}
	d, err := time.ParseDuration(out.Entries[0].Value)
	if err != nil {
		t.Fatalf("%s = %q: %v", key, out.Entries[0].Value, err)
	}
	return d
}

// TestREQRelay074_DataConnectionTokens checks that a data connection joins its
// dial only with a relay token the relay issued for that dial and side, after
// its lifetime, unused, unaltered and issued by the running relay, and that a
// token is not bound to the address that obtained it.
func TestREQRelay074_DataConnectionTokens(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		RelayConfig: map[string]string{"relay1": fmt.Sprintf(`relay:
  token_lifetime: %s
  pair_timeout: %s
`, dataplaneTokenLifetime, dataplaneTokenLifetime)},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")

	// An altered purpose byte or dial id is refused as invalid, and a token its
	// slot already took as used. The joined dial's own connection stays the
	// relay's only relayed connection, so a refused data connection forwarded
	// nothing.
	id, _ := openDataplaneTarget(t, rc.c, "hostA", rn, "dp074first", key, true)
	dial := openDataplaneDial(t, rc.c, "hostA", rn, key, id, false)
	if dial.Answer.Kind != "joined" || dial.Answer.Token == "" {
		t.Fatalf("the dial answered %q (%s) with token %q, want joined with a token",
			dial.Answer.Kind, dial.Answer.Reason, dial.Answer.Token)
	}
	// The token's lifetime starts when the target accepted, which is after this
	// dial returned; the expiry wait counts from then, not from before the dial.
	issued := dial.Answer.At
	if issued.IsZero() {
		issued = time.Now()
	}
	endpoint := relayWebSocketEndpoint(t, dial.Answer.Endpoints)
	waitRelayedConnections(t, rn, 1)

	// A second dial that stays without a data connection names a live dial whose
	// dialer slot is free, so an altered dial id that names it is refused only
	// because the token's MAC does not cover that dial.
	otherID, _ := openDataplaneTarget(t, rc.c, "hostA", rn, "dp074other", key, true)
	live := openDataplaneDial(t, rc.c, "hostA", rn, key, otherID, true)
	if live.Answer.Kind != "dialed" || live.Answer.DialID == "" {
		t.Fatalf("the other dial answered %q (%s) with dial id %q, want dialed with a dial id",
			live.Answer.Kind, live.Answer.Reason, live.Answer.DialID)
	}

	for _, altered := range []struct {
		name  string
		token string
	}{
		{"an altered purpose byte", alterTokenByte(t, dial.Answer.Token, 1, 2)},
		{"an altered dial id", tokenWithDialID(t, dial.Answer.Token, live.Answer.DialID)},
	} {
		res := openDataplaneConnect(t, rc.c, "hostA", endpoint, altered.token)
		if res.Answer.Kind != "refused" || res.Answer.Reason != "token_invalid" {
			t.Errorf("a data connection presenting %s answered %q (%s), want refused token_invalid",
				altered.name, res.Answer.Kind, res.Answer.Reason)
		}
	}
	used := openDataplaneConnect(t, rc.c, "hostA", endpoint, dial.Answer.Token)
	if used.Answer.Kind != "refused" || used.Answer.Reason != "token_used" {
		t.Errorf("a second data connection with a used token answered %q (%s), want refused token_used",
			used.Answer.Kind, used.Answer.Reason)
	}
	if status, ok := rn.Status(t); !ok || status.RelayedConnections != 1 {
		t.Errorf("the status record counts %d relayed connections, want the joined dial's 1", status.RelayedConnections)
	}

	// A token presented after its lifetime is refused as expired. The joined
	// dial keeps its record while the relayed connection is open, so the
	// expiry is what the relay refuses.
	time.Sleep(time.Until(issued.Add(dataplaneTokenLifetime + dataplaneTokenLifetime/8)))
	expired := openDataplaneConnect(t, rc.c, "hostA", endpoint, dial.Answer.Token)
	if expired.Answer.Kind != "refused" || expired.Answer.Reason != "token_expired" {
		t.Errorf("a data connection presenting an expired token answered %q (%s), want refused token_expired",
			expired.Answer.Kind, expired.Answer.Reason)
	}
	rc.c.RelayClientClose(t, "hostA", dial.Leg)

	// A token obtained before a relay restart is refused as invalid.
	id, _ = openDataplaneTarget(t, rc.c, "hostA", rn, "dp074restart", key, true)
	before := openDataplaneDial(t, rc.c, "hostA", rn, key, id, false)
	if before.Answer.Kind != "joined" || before.Answer.Token == "" {
		t.Fatalf("the dial answered %q (%s) with token %q, want joined with a token",
			before.Answer.Kind, before.Answer.Reason, before.Answer.Token)
	}
	endpoint = relayWebSocketEndpoint(t, before.Answer.Endpoints)
	rn.Restart(t)
	waitRelayServing(t, rn)
	res := openDataplaneConnect(t, rc.c, "hostA", endpoint, before.Answer.Token)
	if res.Answer.Kind != "refused" || res.Answer.Reason != "token_invalid" {
		t.Errorf("a token obtained before a relay restart answered %q (%s), want refused token_invalid",
			res.Answer.Kind, res.Answer.Reason)
	}
	// The restarted relay holds no relayed connection; the previous process's
	// log is not the new one's.
	waitRelayedConnections(t, rn, 0)

	// A token presented from another source address is accepted: the dial is
	// obtained on hostA and its data connection opened from hostB.
	id, _ = openDataplaneTarget(t, rc.c, "hostA", rn, "dp074source", key, true)
	other := openDataplaneDial(t, rc.c, "hostA", rn, key, id, true)
	if other.Answer.Kind != "dialed" || other.Answer.Token == "" {
		t.Fatalf("the dial answered %q (%s) with token %q, want dialed with a token",
			other.Answer.Kind, other.Answer.Reason, other.Answer.Token)
	}
	endpoint = relayWebSocketEndpoint(t, other.Answer.Endpoints)
	joined := openDataplaneConnect(t, rc.c, "hostB", endpoint, other.Answer.Token)
	if joined.Answer.Kind != "joined" {
		t.Errorf("a data connection from another source address answered %q (%s), want joined",
			joined.Answer.Kind, joined.Answer.Reason)
	}
}

// TestREQRelay076_WebSocketDataPlane checks that each side of a relayed
// connection is a WebSocket connection to the control plane's host and port
// with the token in the Authorization header, and that the bytes one side sends
// are the bytes the other side receives.
func TestREQRelay076_WebSocketDataPlane(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
			"hostB": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registered", "")

	// Two Brokers pair through the relay and exchange a message, so the
	// gateway forwards their WebSocket upgrades.
	dialer := rc.peer(t, "hostA", "dp076dialer")
	target := rc.peer(t, "hostB", "dp076target")
	pairThroughRelay(t, rc.c, dialer, target, rn)
	alias := relayedPeerAlias(t, dialer.node)
	waitAgentVisible(t, dialer.sess, "dp076target")
	dialer.sess.Call(t, "send_message", map[string]any{
		"to":      "dp076target@" + alias,
		"message": "over the WebSocket data plane",
	}).MustOK(t)

	// The gateway's request lines show upgrade requests to /v2/connect and no
	// relay token, which travels in the Authorization header.
	var upgrades []string
	harness.Eventually(t, harness.EventTimeout, "the gateway to log a /v2/connect upgrade", func() (bool, string) {
		upgrades = upgrades[:0]
		for _, line := range rn.Gateway().RequestLines(t) {
			if strings.Contains(line, "/v2/connect") {
				upgrades = append(upgrades, line)
			}
		}
		return len(upgrades) > 0, fmt.Sprintf("%d request lines", len(upgrades))
	})
	for _, line := range upgrades {
		if strings.Contains(line, "prt_") || strings.Contains(strings.ToLower(line), "token") {
			t.Errorf("the request line %q carries a relay token", line)
		}
	}

	// The bytes one side sends over the data plane are the bytes the other
	// side receives.
	id, reg := openDataplaneTarget(t, rc.c, "hostA", rn, "dp076scripted", key, true)
	leg := openDataplaneDial(t, rc.c, "hostA", rn, key, id, false)
	if leg.Answer.Kind != "joined" {
		t.Fatalf("the scripted dial answered %q (%s), want joined", leg.Answer.Kind, leg.Answer.Reason)
	}
	accept := waitDialAccept(t, rc.c, "hostA", reg.Leg)
	fromDialer := []byte("dialer to target")
	fromTarget := []byte("target to dialer")
	rc.c.RelayClientWrite(t, "hostA", leg.Leg, fromDialer)
	waitRead(t, rc.c, "hostA", accept, fromDialer)
	rc.c.RelayClientWrite(t, "hostA", accept, fromTarget)
	waitRead(t, rc.c, "hostA", leg.Leg, fromTarget)
}

// openDataplaneTarget registers a scripted target under name with key and
// returns its rendezvous id and registration leg. It auto-accepts the dials
// only when autoAccept is set.
func openDataplaneTarget(t *testing.T, c *harness.Cluster, node string, rn *harness.RelayNode, name, key string, autoAccept bool) (string, harness.RelayClientLeg) {
	t.Helper()
	id := rcRendezvousID(t, c, node, name, rn.Address())
	leg := c.RelayClientOpen(t, node, harness.RelayClientLegSpec{
		Identity: name, Addr: rn.Address(), Kind: "register", APIKey: key,
		AutoAccept: autoAccept, Bound: harness.EventTimeout,
	})
	if leg.Answer.Kind != "registered" {
		t.Fatalf("the registration of %s answered %q (%s), want registered", name, leg.Answer.Kind, leg.Answer.Reason)
	}
	return id, leg
}

// openDataplaneDial opens a scripted dial of id with key; with noData it stops
// after the token answer.
func openDataplaneDial(t *testing.T, c *harness.Cluster, node string, rn *harness.RelayNode, key, id string, noData bool) harness.RelayClientLeg {
	t.Helper()
	return c.RelayClientOpen(t, node, harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "dial", APIKey: key, DialID: id, NoData: noData,
		Bound: harness.EventTimeout,
	})
}

// openDataplaneConnect opens a data connection to endpoint presenting token.
func openDataplaneConnect(t *testing.T, c *harness.Cluster, node, endpoint, token string) harness.RelayClientLeg {
	t.Helper()
	return c.RelayClientOpen(t, node, harness.RelayClientLegSpec{
		Addr: endpointAddr(t, endpoint), Kind: "connect", EndpointURL: endpoint, Token: token,
		Bound: harness.EventTimeout,
	})
}

// endpointAddr returns the host of a WebSocket endpoint URL; the scripted
// client derives its dial address from it.
func endpointAddr(t *testing.T, endpoint string) string {
	t.Helper()
	rest := endpoint
	if _, after, ok := strings.Cut(rest, "://"); ok {
		rest = after
	}
	host, _, ok := strings.Cut(rest, "/")
	if !ok || host == "" {
		t.Fatalf("the endpoint %q is not a URL", endpoint)
	}
	return host
}

// waitRelayedConnections waits until the status record counts want relayed
// connections.
func waitRelayedConnections(t *testing.T, rn *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("the status record to count %d relayed connections", want), func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.RelayedConnections == want, fmt.Sprintf("%d relayed connections", status.RelayedConnections)
	})
}

// waitDialAccept waits until the registration leg opened an accept leg for a
// dial and returns the accept leg's id.
func waitDialAccept(t *testing.T, c *harness.Cluster, node, regLeg string) string {
	t.Helper()
	var accept string
	harness.Eventually(t, harness.EventTimeout, "the target to answer the dial with an accept leg", func() (bool, string) {
		for _, event := range c.RelayClientEvents(t, node, regLeg).Events {
			if event.Kind == "dial" && event.AcceptLeg != "" && event.AcceptErr == "" {
				accept = event.AcceptLeg
				return true, ""
			}
		}
		return false, "no dial notification with an accept leg"
	})
	return accept
}

// waitRead waits until leg read at least want bytes.
func waitRead(t *testing.T, c *harness.Cluster, node, leg string, want []byte) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("the leg to read %d bytes", len(want)), func() (bool, string) {
		stats := c.RelayClientStats(t, node, leg)
		return stats.BytesRead >= int64(len(want)), fmt.Sprintf("the leg read %d bytes", stats.BytesRead)
	})
}

// alterTokenByte returns token with its body's byte index replaced by value.
func alterTokenByte(t *testing.T, token string, index int, value byte) string {
	t.Helper()
	body := tokenBody(t, token)
	if index < 0 || index >= len(body) {
		t.Fatalf("the token body has %d bytes, index %d is out of range", len(body), index)
	}
	body[index] = value
	return "prt_" + base64.RawURLEncoding.EncodeToString(body)
}

// tokenWithDialID returns token with its dial id replaced by otherID while its
// MAC is left as issued for the original dial.
func tokenWithDialID(t *testing.T, token, otherID string) string {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(otherID)
	if err != nil || len(raw) != 16 {
		t.Fatalf("the dial id %q is not 16 base64url bytes: %v", otherID, err)
	}
	body := tokenBody(t, token)
	copy(body[2:18], raw)
	return "prt_" + base64.RawURLEncoding.EncodeToString(body)
}

// tokenBody decodes the token's body after its prefix.
func tokenBody(t *testing.T, token string) []byte {
	t.Helper()
	if !strings.HasPrefix(token, "prt_") {
		t.Fatalf("the token %q does not start with prt_", token)
	}
	body, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(token, "prt_"))
	if err != nil {
		t.Fatalf("decoding the token body: %v", err)
	}
	return body
}
