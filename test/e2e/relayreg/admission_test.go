//go:build e2e

package relayreg

import (
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// requireRefused checks that a leg was refused with the given code and limit.
func requireRefused(t *testing.T, what string, leg harness.RelayClientLeg, code, limit string) {
	t.Helper()
	if leg.Answer.Kind != "refused" {
		t.Fatalf("%s answered %q (%s), want refused with %s/%s", what, leg.Answer.Kind, leg.Answer.Reason, code, limit)
	}
	if leg.Answer.Reason != code || leg.Answer.Limit != limit {
		t.Fatalf("%s refused with %s/%s, want %s/%s", what, leg.Answer.Reason, leg.Answer.Limit, code, limit)
	}
}

// dialWithoutData opens a dial of key to id that answers without opening its
// data connection.
func dialWithoutData(t *testing.T, c *harness.Cluster, node string, rn *harness.RelayNode, key, id string) harness.RelayClientLeg {
	t.Helper()
	return c.RelayClientOpen(t, node, harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "dial", APIKey: key, DialID: id,
		NoData: true, Bound: harness.EventTimeout,
	})
}

// dialAndJoin opens a dial of key to id and fails the test unless it joins.
func dialAndJoin(t *testing.T, c *harness.Cluster, node string, rn *harness.RelayNode, key, id string) string {
	t.Helper()
	return openScriptedDial(t, c, node, rn, key, id)
}

// meLimits is the part of GET /v2/me the admission tests read.
type meLimits struct {
	Limits struct {
		RelayedConnections      int `json:"relayed_connections"`
		ControlConnections      int `json:"control_connections"`
		AttemptsPerMinute       int `json:"attempts_per_minute"`
		DialsPerTargetPerMinute int `json:"dials_per_target_per_minute"`
	} `json:"limits"`
}

// authHeader returns the headers that present key as the relay API key, or
// nil for no credential.
func authHeader(key string) map[string]string {
	if key == "" {
		return nil
	}
	return map[string]string{"Authorization": "Bearer " + key}
}

// readMeLimits asks the relay for the limits in force for key and decodes
// them.
func readMeLimits(t *testing.T, c *harness.Cluster, node string, rn *harness.RelayNode, key string) meLimits {
	t.Helper()
	leg := c.RelayClientOpen(t, node, harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "request", Bound: harness.EventTimeout,
		Request: &harness.RelayClientRequest{Method: "GET", Path: "/v2/me", Header: authHeader(key)},
	})
	if leg.Answer.Kind != "answered" || leg.Answer.Status != 200 {
		t.Fatalf("GET /v2/me answered %q (%s) with status %d, want 200", leg.Answer.Kind, leg.Answer.Reason, leg.Answer.Status)
	}
	var out meLimits
	if err := json.Unmarshal(leg.Answer.Body, &out); err != nil {
		t.Fatalf("decoding GET /v2/me: %v", err)
	}
	return out
}

// TestREQRelay085_PendingDialsChargedToDialer checks that a dial whose data
// connections the relay has not joined counts against the dialer's relay user
// and against the dialer's allowance of eight pending dials to one target
// relay user, and never against the target relay user.
func TestREQRelay085_PendingDialsChargedToDialer(t *testing.T) {
	t.Run("nine pending dials to one target user", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"u", "v"}},
			// A short token lifetime ends the pending dials, so the test
			// reaches the admitted dial after every pending one has ended.
			RelayConfig: map[string]string{"relay1": `relay:
  token_lifetime: 2s
  pair_timeout: 1s
`},
		})
		rn := rc.relay(t, "relay1")
		waitRelayAdopted(t, rn, 2, 2)
		uKey := rc.key(t, "relay1", "u")
		vKey := rc.key(t, "relay1", "v")

		vID, _ := openScriptedRegisteredLeg(t, rc.c, "hostA", rn, "vtarget", vKey)

		// V's limit of 32 relayed connections gives the dialer a share of 16,
		// so the allowance of 8 pending dials is the first check the ninth
		// dial meets.
		for i := 0; i < 8; i++ {
			leg := dialWithoutData(t, rc.c, "hostA", rn, uKey, vID)
			if leg.Answer.Kind != "dialed" {
				t.Fatalf("pending dial %d answered %q (%s), want dialed", i+1, leg.Answer.Kind, leg.Answer.Reason)
			}
		}
		ninth := dialWithoutData(t, rc.c, "hostA", rn, uKey, vID)
		requireRefused(t, "a ninth pending dial to one target user", ninth, "user_limit", "pending_dials")

		// After the pending dials reach their token lifetime, the same dial is
		// admitted; once that probe dial has ended too, a dial joins.
		harness.Eventually(t, harness.EventTimeout, "the pending dials to end", func() (bool, string) {
			probe := dialWithoutData(t, rc.c, "hostA", rn, uKey, vID)
			if probe.Answer.Kind != "dialed" {
				return false, probe.Answer.Kind + " " + probe.Answer.Reason
			}
			rc.c.RelayClientClose(t, "hostA", probe.Leg)
			return true, ""
		})
		time.Sleep(2500 * time.Millisecond)
		if leg := dialScripted(t, rc.c, "hostA", rn, uKey, vID); leg.Answer.Kind != "joined" {
			t.Errorf("a dial after the pending dials ended answered %q (%s), want joined", leg.Answer.Kind, leg.Answer.Reason)
		}
	})

	t.Run("pending dials do not charge the target user", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"u1", "u2", "w", "v"}},
			RelayConfig: map[string]string{"relay1": `user_limits:
  v:
    relayed_connections: 4
`},
		})
		rn := rc.relay(t, "relay1")
		waitRelayAdopted(t, rn, 4, 4)
		vKey := rc.key(t, "relay1", "v")
		vID, _ := openScriptedRegisteredLeg(t, rc.c, "hostA", rn, "vtarget", vKey)

		// Four pending dials to V hold all four of V's relayed connections
		// would-be slots if a pending dial charged the target.
		for _, key := range []string{rc.key(t, "relay1", "u1"), rc.key(t, "relay1", "u2")} {
			for i := 0; i < 2; i++ {
				leg := dialWithoutData(t, rc.c, "hostA", rn, key, vID)
				if leg.Answer.Kind != "dialed" {
					t.Fatalf("a pending dial answered %q (%s), want dialed", leg.Answer.Kind, leg.Answer.Reason)
				}
			}
		}

		// W's dial to V's registration is still joined, so the pending dials
		// took nothing from V's limit.
		if leg := dialScripted(t, rc.c, "hostA", rn, rc.key(t, "relay1", "w"), vID); leg.Answer.Kind != "joined" {
			t.Errorf("a third user's dial to the target answered %q (%s), want joined", leg.Answer.Kind, leg.Answer.Reason)
		}
	})
}

// TestREQRelay086_DialerShareOfTargetLimit checks that the dialer's
// not-yet-joined dials and its first 20 seconds of joined connections to one
// target relay user stay within half that user's relayed-connection limit, and
// that later connections and dials to the dialer's own user are not held to
// it.
func TestREQRelay086_DialerShareOfTargetLimit(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"u", "w", "v"}},
		RelayConfig: map[string]string{"relay1": `relay:
  token_lifetime: 2s
  pair_timeout: 1s
user_limits:
  u:
    relayed_connections: 32
  v:
    relayed_connections: 8
`},
	})
	rn := rc.relay(t, "relay1")
	waitRelayAdopted(t, rn, 3, 3)
	uKey := rc.key(t, "relay1", "u")
	vKey := rc.key(t, "relay1", "v")
	wKey := rc.key(t, "relay1", "w")
	vID, _ := openScriptedRegisteredLeg(t, rc.c, "hostA", rn, "vtarget", vKey)

	// Four pending dials fill U's share of V's limit, which is half of eight.
	for i := 0; i < 4; i++ {
		leg := dialWithoutData(t, rc.c, "hostA", rn, uKey, vID)
		if leg.Answer.Kind != "dialed" {
			t.Fatalf("pending dial %d answered %q (%s), want dialed", i+1, leg.Answer.Kind, leg.Answer.Reason)
		}
	}
	fifth := dialWithoutData(t, rc.c, "hostA", rn, uKey, vID)
	requireRefused(t, "a fifth pending dial to one target user", fifth, "user_limit", "target_share")

	// The pending dials end at their token lifetime.
	harness.Eventually(t, harness.EventTimeout, "the pending dials to end", func() (bool, string) {
		leg := dialWithoutData(t, rc.c, "hostA", rn, uKey, vID)
		if leg.Answer.Kind == "dialed" {
			rc.c.RelayClientClose(t, "hostA", leg.Leg)
			return true, ""
		}
		return false, leg.Answer.Kind + " " + leg.Answer.Reason
	})
	time.Sleep(2500 * time.Millisecond)

	// Four joined connections fill the share's handshake window for 20
	// seconds.
	joined := make([]string, 0, 4)
	for i := 0; i < 4; i++ {
		joined = append(joined, dialAndJoin(t, rc.c, "hostA", rn, uKey, vID))
	}
	overShare := dialWithoutData(t, rc.c, "hostA", rn, uKey, vID)
	requireRefused(t, "a dial while four joined connections of the same target user are in their handshake window", overShare, "user_limit", "target_share")

	// Another relay user's dial is joined while U's share is full.
	wJoined := dialAndJoin(t, rc.c, "hostA", rn, wKey, vID)

	// Six joined connections to U's own user within 20 seconds do not count
	// toward a share and are joined.
	uSelfID, _ := openScriptedRegisteredLeg(t, rc.c, "hostA", rn, "uself", uKey)
	for i := 0; i < 6; i++ {
		dialAndJoin(t, rc.c, "hostA", rn, uKey, uSelfID)
	}

	// More than 20 seconds after the fourth join, the earlier joined
	// connections have left the share, so U joins two more to V; every
	// connection stays up and V stays under its limit of eight.
	time.Sleep(21 * time.Second)
	joined = append(joined, dialAndJoin(t, rc.c, "hostA", rn, uKey, vID), dialAndJoin(t, rc.c, "hostA", rn, uKey, vID))
	for i, leg := range append(joined, wJoined) {
		if events := rc.c.RelayClientEvents(t, "hostA", leg); events.Closed {
			t.Errorf("relayed connection %d closed, want it to stay up", i+1)
		}
	}

	// The relayreg topology holds at most four Brokers, so the acceptance's six
	// Brokers of U are built as V's Broker on hostD and U's Brokers on hostA,
	// hostB and hostC paired with it at once, then scripted joins of U.
	t.Run("six Brokers of U pair with V's Broker", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 4,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"u", "v"}},
			RelayConfig: map[string]string{"relay1": `relay:
  token_lifetime: 2s
  pair_timeout: 1s
user_limits:
  u:
    relayed_connections: 32
  v:
    relayed_connections: 8
`},
			UserEntries: map[string][]relayUserEntry{
				"hostA": {{Relay: "relay1", User: "u", Name: "home", Register: true}},
				"hostB": {{Relay: "relay1", User: "u", Name: "home", Register: true}},
				"hostC": {{Relay: "relay1", User: "u", Name: "home", Register: true}},
				"hostD": {{Relay: "relay1", User: "v", Name: "home", Register: true}},
			},
		})
		rn := rc.relay(t, "relay1")
		waitRelayAdopted(t, rn, 2, 2)
		for _, node := range []string{"hostA", "hostB", "hostC", "hostD"} {
			waitRelayState(t, rc.broker(t, node), "home", "registered", "")
		}
		uKey := rc.key(t, "relay1", "u")
		vKey := rc.key(t, "relay1", "v")
		vID := relayaddrIDOf(t, rc, "hostD")

		// Three of U's Brokers pair with V's Broker at once, each end-to-end
		// handshake completing over the relay.
		vPeer := rc.peer(t, "hostD", "share86v")
		var dialers []*relayPeer
		for _, pair := range []struct{ node, session string }{
			{"hostA", "share86a"}, {"hostB", "share86b"}, {"hostC", "share86c"},
		} {
			u := rc.peer(t, pair.node, pair.session)
			pairThroughRelay(t, rc.c, u, vPeer, rn)
			dialers = append(dialers, u)
		}

		// One scripted join of U to a registration of V fills the share of four
		// (half of V's eight), within the 20-second window of the three joins.
		scriptedVID, scriptedVLeg := openScriptedRegisteredLeg(t, rc.c, "hostA", rn, "share86vt", vKey)
		firstJoin := dialScripted(t, rc.c, "hostA", rn, uKey, scriptedVID)
		if firstJoin.Answer.Kind != "joined" {
			t.Fatalf("the scripted join that fills U's share answered %q (%s), want joined", firstJoin.Answer.Kind, firstJoin.Answer.Reason)
		}

		// A fifth dial while the four are joined is refused for the share.
		fifth := dialWithoutData(t, rc.c, "hostA", rn, uKey, vID)
		requireRefused(t, "a fifth U dial to V while four are in their 20-second window", fifth, "user_limit", "target_share")

		// More than 20 seconds after the fourth join, the earlier joins have left
		// the share, and U joins two more scripted connections, each carrying bytes
		// both ways.
		time.Sleep(21 * time.Second)
		acceptFor := func(dialLeg string) string {
			t.Helper()
			var accept string
			harness.Eventually(t, harness.EventTimeout, "the scripted target to answer the dial", func() (bool, string) {
				for _, event := range rc.c.RelayClientEvents(t, "hostA", scriptedVLeg.Leg).Events {
					if event.Kind == "dial" && event.DialID == dialLeg && event.AcceptLeg != "" && event.AcceptErr == "" {
						accept = event.AcceptLeg
						return true, ""
					}
				}
				return false, "no accept leg for " + dialLeg
			})
			return accept
		}
		carryBothWays := func(label string) (string, string) {
			t.Helper()
			join := dialScripted(t, rc.c, "hostA", rn, uKey, scriptedVID)
			if join.Answer.Kind != "joined" {
				t.Fatalf("%s answered %q (%s), want joined", label, join.Answer.Kind, join.Answer.Reason)
			}
			accept := acceptFor(join.Answer.DialID)
			fromDialer := []byte("from the dialer " + label)
			fromTarget := []byte("from the target " + label)
			rc.c.RelayClientWrite(t, "hostA", join.Leg, fromDialer)
			rc.c.RelayClientWrite(t, "hostA", accept, fromTarget)
			waitRead(t, rc.c, "hostA", accept, fromDialer)
			waitRead(t, rc.c, "hostA", join.Leg, fromTarget)
			return join.Leg, accept
		}
		secondA, secondAAccept := carryBothWays("first later join")
		thirdA, thirdAAccept := carryBothWays("second later join")

		// All six relayed connections of U are joined and stay up: the three
		// Brokers' links, the join that filled the share, and the two later joins.
		for i, dialer := range dialers {
			if !linkConnected(t, dialer.node, relayedPeerAlias(t, dialer.node)) {
				t.Errorf("U's Broker %d is no longer linked to V through the relay", i+1)
			}
		}
		for _, leg := range []string{firstJoin.Leg, secondA, secondAAccept, thirdA, thirdAAccept} {
			if rc.c.RelayClientEvents(t, "hostA", leg).Closed {
				t.Errorf("a relayed connection of U closed, want all six to stay up")
			}
		}
	})
}

// TestREQRelay087_ControlConnectionsBounded checks the per-relay-user limit on
// control-plane connections, the connection a refused or unauthenticated
// answer closes, accepts counted as attempts, and the exemption of idle
// connections a trusted gateway keeps for reuse.
func TestREQRelay087_ControlConnectionsBounded(t *testing.T) {
	t.Run("five control connections with a limit of four", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers:   4,
			Relays:    1,
			RelayMode: harness.RelayModeSelfSigned,
			Users:     map[string][]string{"relay1": {"u", "v"}},
			RelayConfig: map[string]string{"relay1": `user_limits:
  u:
    control_connections: 4
`},
		})
		rn := rc.relay(t, "relay1")
		waitRelayAdopted(t, rn, 2, 2)
		uKey := rc.key(t, "relay1", "u")

		// V registers and is joined throughout.
		vKey := rc.key(t, "relay1", "v")
		for _, node := range []string{"hostC", "hostD"} {
			setRelayEntry(t, rc.broker(t, node), rn.Entry("home", vKey, true))
			waitRelayState(t, rc.broker(t, node), "home", "registered", "")
		}
		dialV := rc.peer(t, "hostC", "control87c")
		targetV := rc.peer(t, "hostD", "control87d")
		if failure := connectThroughRelay(t, rc.c, dialV, targetV, rn); failure != "" {
			t.Fatalf("V's relayed link failed: %s", failure)
		}

		// Four connections each send one GET /v2/me and stay open; the fifth
		// is refused and closed.
		var held []string
		for i := 0; i < 4; i++ {
			leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
				Addr: rn.Address(), Kind: "request", Bound: harness.EventTimeout,
				Request: &harness.RelayClientRequest{Method: "GET", Path: "/v2/me", Header: authHeader(uKey), KeepOpen: true},
			})
			if leg.Answer.Kind != "answered" || leg.Answer.Status != 200 {
				t.Fatalf("control connection %d answered %q (%s) with status %d, want 200", i+1, leg.Answer.Kind, leg.Answer.Reason, leg.Answer.Status)
			}
			held = append(held, leg.Leg)
		}
		fifthLeg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "request", Bound: harness.EventTimeout,
			Request: &harness.RelayClientRequest{Method: "GET", Path: "/v2/me", Header: authHeader(uKey), KeepOpen: true},
		})
		requireRefused(t, "a fifth control connection", fifthLeg, "user_limit", "control_connections")
		if fifthLeg.Answer.Status != 429 {
			t.Errorf("the fifth control connection answered status %d, want 429", fifthLeg.Answer.Status)
		}
		harness.Eventually(t, harness.EventTimeout, "the refused control connection to close", func() (bool, string) {
			return rc.c.RelayClientEvents(t, "hostA", fifthLeg.Leg).Closed, "the connection stayed open"
		})
		for i, leg := range held {
			if events := rc.c.RelayClientEvents(t, "hostA", leg); events.Closed {
				t.Errorf("control connection %d closed, want it to stay open", i+1)
			}
		}
	})

	t.Run("a keepalive for an unknown registration", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"u"}},
		})
		rn := rc.relay(t, "relay1")
		waitRelayAdopted(t, rn, 1, 1)
		leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "request", Bound: harness.EventTimeout,
			Request: &harness.RelayClientRequest{Method: "POST", Path: "/v2/registrations/nosuchregistration/keepalive", Header: authHeader(rc.key(t, "relay1", "u"))},
		})
		if leg.Answer.Kind != "refused" || leg.Answer.Status != 404 {
			t.Errorf("a keepalive for an unknown registration answered %q (%s) with status %d, want refused with 404", leg.Answer.Kind, leg.Answer.Reason, leg.Answer.Status)
		}
		harness.Eventually(t, harness.EventTimeout, "the unanswered keepalive connection to close", func() (bool, string) {
			return rc.c.RelayClientEvents(t, "hostA", leg.Leg).Closed, "the connection stayed open"
		})
	})

	t.Run("accepts of random dial ids count as attempts", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"u"}},
			RelayConfig: map[string]string{"relay1": `user_limits:
  u:
    attempts_per_minute: 2
`},
		})
		rn := rc.relay(t, "relay1")
		waitRelayAdopted(t, rn, 1, 1)
		uKey := rc.key(t, "relay1", "u")
		for i := 0; i < 2; i++ {
			leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
				Addr: rn.Address(), Kind: "accept", APIKey: uKey, AcceptID: fmt.Sprintf("nodial%d", i), Bound: harness.EventTimeout,
			})
			if leg.Answer.Kind != "refused" || leg.Answer.Status != 404 {
				t.Fatalf("accept %d of a random dial id answered %q (%s) with status %d, want 404", i+1, leg.Answer.Kind, leg.Answer.Reason, leg.Answer.Status)
			}
		}
		third := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "accept", APIKey: uKey, AcceptID: "nodial3", Bound: harness.EventTimeout,
		})
		requireRefused(t, "an accept beyond the attempts limit", third, "user_limit", "attempts_per_minute")
	})

	t.Run("a request with an unsupported method before any credential", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"u"}},
		})
		rn := rc.relay(t, "relay1")
		waitRelayAdopted(t, rn, 1, 1)
		leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "request", Bound: harness.EventTimeout,
			Request: &harness.RelayClientRequest{Method: "DELETE", Path: "/v2/info"},
		})
		if leg.Answer.Kind != "refused" || leg.Answer.Status != 405 {
			t.Errorf("an unsupported method before any credential answered %q (%s) with status %d, want refused with 405", leg.Answer.Kind, leg.Answer.Reason, leg.Answer.Status)
		}
		harness.Eventually(t, harness.EventTimeout, "the unauthenticated answer to close its connection", func() (bool, string) {
			return rc.c.RelayClientEvents(t, "hostA", leg.Leg).Closed, "the connection stayed open"
		})
	})

	t.Run("keepalives over a trusted gateway's pooled connections", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 4,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"u", "v"}},
			RelaySpec: map[string]harness.RelayNodeSpec{
				"relay1": {Env: relayTimeFactorEnv()},
			},
			BrokerEnv: map[string]string{
				"PEERS_TEST_RELAY_CLIENT_HEARTBEAT_FLOOR": (5 * time.Second / relayWaitDivisor).String(),
			},
			RelayConfig: map[string]string{"relay1": `relay:
  heartbeat_interval: 5s
  registration_timeout: 30s
user_limits:
  u:
    control_connections: 4
`},
		})
		rn := rc.relay(t, "relay1")
		waitRelayAdopted(t, rn, 2, 2)
		uKey := rc.key(t, "relay1", "u")
		// Switch the upstream pool on before U's Broker opens any connection, so
		// its request connection starts in pool mode; a client connection already
		// open keeps the mode it started with.
		rn.Gateway().PoolUpstream(t, 20)
		setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", uKey, true))
		waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")

		// V registers and is joined throughout, over the same gateway and its
		// pool.
		vKey := rc.key(t, "relay1", "v")
		for _, node := range []string{"hostC", "hostD"} {
			setRelayEntry(t, rc.broker(t, node), rn.Entry("home", vKey, true))
			waitRelayState(t, rc.broker(t, node), "home", "registered", "")
		}
		dialV := rc.peer(t, "hostC", "control87c")
		targetV := rc.peer(t, "hostD", "control87d")
		if failure := connectThroughRelay(t, rc.c, dialV, targetV, rn); failure != "" {
			t.Fatalf("V's relayed link failed: %s", failure)
		}

		// Count only the upstream connections that carried U's keepalives. U's
		// Broker runs on hostA, while V's Brokers on hostC and hostD and their
		// stream and data upgrades use upstream connections of their own; an
		// unfiltered count would reach five without a single pooled connection
		// of U's.
		uHost := rc.c.Addr("hostA", "net")
		uKeepalives := func() (int, map[string]struct{}) {
			upstreams := map[string]struct{}{}
			keepalives := 0
			for _, request := range rn.Gateway().RequestUpstreams(t) {
				fields := strings.Fields(request.Line)
				if len(fields) < 2 || !strings.HasSuffix(fields[1], "/keepalive") {
					continue
				}
				clientHost, _, err := net.SplitHostPort(request.Client)
				if err != nil || clientHost != uHost {
					continue
				}
				keepalives++
				upstreams[request.Upstream] = struct{}{}
			}
			return keepalives, upstreams
		}
		// controlRefusal reports the first refusal of a request for the
		// control-connection limit in the relay's connection log.
		controlRefusal := func() (bool, string) {
			records, _ := rn.ConnLog(t)
			for _, record := range records {
				if record.Kind == "refused" && record.Code == "user_limit" && record.Limit == "control_connections" {
					return true, fmt.Sprintf("%+v", record)
				}
			}
			return false, ""
		}

		// The relay divides its heartbeat by relayWaitDivisor and the Broker's
		// floor on it to match, so keepalives arrive at the cadence of the five
		// real minutes the requirement names. Observe until the gateway has
		// forwarded the forty requests and U's keepalives have spread over more
		// than the four upstream connections its limit allows, or until the upper
		// bound, so a slow runner fails with the counts it reached instead of
		// betting on a fixed window. A control-connection refusal fails at once.
		const (
			wantedRequests  = 40
			wantedUpstreams = 5 // one more than the four the limit allows
			observeBound    = 90 * time.Second
		)
		deadline := time.Now().Add(observeBound)
		for {
			time.Sleep(time.Second)
			waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
			if refused, detail := controlRefusal(); refused {
				t.Fatalf("a request was refused for the control-connection limit during the observation: %s", detail)
			}
			_, upstreams := uKeepalives()
			if len(rn.Gateway().RequestLines(t)) >= wantedRequests && len(upstreams) >= wantedUpstreams {
				break
			}
			if time.Now().After(deadline) {
				break
			}
		}

		if refused, detail := controlRefusal(); refused {
			t.Errorf("a request was refused for the control-connection limit: %s", detail)
		}
		if lines := rn.Gateway().RequestLines(t); len(lines) < wantedRequests {
			t.Errorf("the gateway forwarded %d requests within %s, want at least %d: the keepalives never spread over many pooled connections", len(lines), observeBound, wantedRequests)
		}
		keepalives, upstreams := uKeepalives()
		if keepalives == 0 {
			t.Errorf("the gateway recorded no keepalive from U's Broker on %s", uHost)
		}
		if len(upstreams) < wantedUpstreams {
			t.Errorf("U's keepalives arrived over %d upstream connections within %s, want more than the four its control-connection limit allows", len(upstreams), observeBound)
		}
	})
}

// TestREQRelay090_RelayFull checks that a dial beyond the relay's total relayed
// connection limit is refused as the relay being full, without naming a relay
// user, and that the connections already up stay up.
func TestREQRelay090_RelayFull(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"dialerone", "dialertwo", "targetone", "targettwo", "pairer"}},
		RelayConfig: map[string]string{"relay1": `relay:
  max_relayed_connections: 2
`},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "pairer", Name: "home", Register: false}},
			"hostB": {{Relay: "relay1", User: "pairer", Name: "home", Register: true}},
		},
	})
	rn := rc.relay(t, "relay1")
	waitRelayAdopted(t, rn, 5, 5)
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registered", "")

	// Two relayed connections between other relay users fill the relay.
	var links []string
	for _, pair := range []struct{ target, dialer string }{
		{"targetone", "dialerone"},
		{"targettwo", "dialertwo"},
	} {
		id, _ := openScriptedRegisteredLeg(t, rc.c, "hostA", rn, pair.target+"registration", rc.key(t, "relay1", pair.target))
		links = append(links, dialAndJoin(t, rc.c, "hostA", rn, rc.key(t, "relay1", pair.dialer), id))
	}

	// A pairing between two Brokers of a third relay user fails with "relay is
	// full" and names no relay user.
	dial := rc.peer(t, "hostA", "full90a")
	target := rc.peer(t, "hostB", "full90b")
	failure := connectThroughRelay(t, rc.c, dial, target, rn)
	if failure == "" {
		t.Fatalf("a pairing through a full relay succeeded")
	}
	if !strings.Contains(failure, "relay is full") {
		t.Errorf("the pairing failure does not state that the relay is full: %s", failure)
	}
	for _, user := range []string{"dialerone", "dialertwo", "targetone", "targettwo", "pairer"} {
		if strings.Contains(failure, user) {
			t.Errorf("the pairing failure names the relay user %q: %s", user, failure)
		}
	}
	for i, leg := range links {
		if events := rc.c.RelayClientEvents(t, "hostA", leg); events.Closed {
			t.Errorf("relayed connection %d closed when a third dial was refused", i+1)
		}
	}
}

// TestREQRelay093_DefaultLimits checks the limits a relay without per-user
// limits applies: 32 relayed connections, 1 MiB/s, 120 dials to one rendezvous
// id per minute, and the rates that admit a Broker's redials at
// link.reconnect_min while its peers reconnect.
func TestREQRelay093_DefaultLimits(t *testing.T) {
	t.Run("32 relayed connections", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"u", "v1", "v2", "v3"}},
		})
		rn := rc.relay(t, "relay1")
		waitRelayAdopted(t, rn, 4, 4)
		uKey := rc.key(t, "relay1", "u")
		if limits := readMeLimits(t, rc.c, "hostA", rn, uKey); limits.Limits.RelayedConnections != 32 {
			t.Fatalf("the relay reports a relayed-connection limit of %d, want 32", limits.Limits.RelayedConnections)
		}

		// The dials spread over three target users, so one target's share of
		// 16 and the allowance of pending dials are never met.
		spread := []struct {
			user  string
			count int
		}{{"v1", 12}, {"v2", 12}, {"v3", 8}}
		held := 0
		for _, target := range spread {
			id, _ := openScriptedRegisteredLeg(t, rc.c, "hostA", rn, target.user+"registration", rc.key(t, "relay1", target.user))
			for i := 0; i < target.count; i++ {
				dialAndJoin(t, rc.c, "hostA", rn, uKey, id)
				held++
			}
		}
		if held != 32 {
			t.Fatalf("held %d relayed connections, want 32", held)
		}
		over := dialWithoutData(t, rc.c, "hostA", rn, uKey, scriptedRendezvousID(t, rc.c, "hostA", "v3registration", rn))
		requireRefused(t, "a 33rd relayed connection", over, "user_limit", "relayed_connections")
	})

	t.Run("one transfer stays at the default bandwidth", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"u", "v"}},
		})
		rn := rc.relay(t, "relay1")
		waitRelayAdopted(t, rn, 2, 2)
		vKey := rc.key(t, "relay1", "v")
		id, registration := openScriptedRegisteredLeg(t, rc.c, "hostA", rn, "bwv93", vKey)
		dial := dialAndJoin(t, rc.c, "hostA", rn, rc.key(t, "relay1", "u"), id)
		accept := joinAcceptLeg(t, rc.c, "hostA", registration.Leg)
		started := time.Now()
		rc.c.RelayClientPump(t, "hostA", dial, harness.RelayClientPumpSpec{Duration: 2 * time.Second})
		elapsed := time.Since(started)
		received := rc.c.RelayClientStats(t, "hostA", accept).BytesRead
		// One MiB/s for the elapsed time plus the bucket's one second's worth
		// and two buffered 32 KiB copies.
		if bound := (int64(elapsed)+2*int64(time.Second))/int64(time.Second)*1048576 + 128*1024; received > bound {
			t.Errorf("the transfer received %d bytes in %s, more than %d at the default 1 MiB/s", received, elapsed, bound)
		}
	})

	t.Run("120 dials to one rendezvous id per minute", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"u"}},
		})
		rn := rc.relay(t, "relay1")
		waitRelayAdopted(t, rn, 1, 1)
		uKey := rc.key(t, "relay1", "u")
		if limits := readMeLimits(t, rc.c, "hostA", rn, uKey); limits.Limits.DialsPerTargetPerMinute != 120 {
			t.Fatalf("the relay reports a dials-to-one-id limit of %d, want 120", limits.Limits.DialsPerTargetPerMinute)
		}
		// Nothing is registered under the id; the rate is checked before the
		// registration is looked up.
		id := scriptedRendezvousID(t, rc.c, "hostA", "nobody93", rn)
		for i := 0; i < 120; i++ {
			leg := dialWithoutData(t, rc.c, "hostA", rn, uKey, id)
			if leg.Answer.Kind != "refused" || leg.Answer.Reason != "target_not_registered" {
				t.Fatalf("dial %d to an unregistered id answered %q (%s), want target_not_registered", i+1, leg.Answer.Kind, leg.Answer.Reason)
			}
		}
		over := dialWithoutData(t, rc.c, "hostA", rn, uKey, id)
		requireRefused(t, "a 121st dial to one rendezvous id", over, "dial_rate_limited", "")
	})

	t.Run("redials at link.reconnect_min are admitted", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 4,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"u"}},
			BrokerConfig: map[string]string{"hostA": `link:
  reconnect_min: 1s
  reconnect_max: 1s
  reconnect_grace: 2m
`},
			UserEntries: map[string][]relayUserEntry{
				"hostA": {{Relay: "relay1", User: "u", Name: "home", Register: true}},
				"hostB": {{Relay: "relay1", User: "u", Name: "home", Register: true}},
				"hostC": {{Relay: "relay1", User: "u", Name: "home", Register: true}},
				"hostD": {{Relay: "relay1", User: "u", Name: "home", Register: true}},
			},
		})
		rn := rc.relay(t, "relay1")
		waitRelayAdopted(t, rn, 1, 1)
		for _, node := range []string{"hostA", "hostB", "hostC", "hostD"} {
			waitRelayState(t, rc.broker(t, node), "home", "registered", "")
		}
		uKey := rc.key(t, "relay1", "u")
		// The default configuration's attempt rate is 600 a minute; the redials
		// below stay under it.
		if limits := readMeLimits(t, rc.c, "hostA", rn, uKey); limits.Limits.AttemptsPerMinute != 600 {
			t.Fatalf("the relay reports an attempts-per-minute limit of %d, want the default 600", limits.Limits.AttemptsPerMinute)
		}

		// hostA links with the three peers through the relay.
		aliases := map[string]string{}
		hostA := rc.peer(t, "hostA", "grace93a")
		for _, node := range []string{"hostB", "hostC", "hostD"} {
			peer := rc.peer(t, node, "grace"+node)
			aliases[node] = pairWithAlias(t, rc.c, hostA, peer, rn)
		}

		// Stop the peers: hostA redials each at reconnect_min while they are gone.
		// Observe a full minute, which covers both one-minute rate windows, and no
		// redial is refused for a limit.
		for node := range aliases {
			rc.broker(t, node).StopBroker(t, syscall.SIGTERM)
		}
		time.Sleep(60 * time.Second)

		// Each peer started again within the two-minute grace period is linked
		// again at the next redial, within one reconnect_min plus a margin.
		for _, node := range []string{"hostB", "hostC", "hostD"} {
			mustStartBroker(t, rc.broker(t, node), "", harness.RelayEntriesYAML(rn.Entry("home", uKey, true)))
			node := node
			harness.Eventually(t, 10*time.Second, "the restarted peer's link to come back", func() (bool, string) {
				return linkConnected(t, rc.broker(t, "hostA"), aliases[node]), "the link to the restarted peer is not connected"
			})
		}

		records, _ := rn.ConnLog(t)
		for _, record := range records {
			if record.Kind == "refused" && record.User == "u" && (record.Code == "user_limit" || record.Code == "dial_rate_limited") {
				t.Errorf("a redial was refused for a limit: code %s, limit %s", record.Code, record.Limit)
			}
		}
	})
}

// TestREQRelay094_SelfDialCountsTwice checks that a relayed connection whose
// dialer and target are the same relay user counts twice against that user's
// limit.
func TestREQRelay094_SelfDialCountsTwice(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"u"}},
		RelayConfig: map[string]string{"relay1": `user_limits:
  u:
    relayed_connections: 4
`},
	})
	rn := rc.relay(t, "relay1")
	waitRelayAdopted(t, rn, 1, 1)
	uKey := rc.key(t, "relay1", "u")
	id, _ := openScriptedRegisteredLeg(t, rc.c, "hostA", rn, "uself94", uKey)

	for i := 0; i < 2; i++ {
		dialAndJoin(t, rc.c, "hostA", rn, uKey, id)
	}
	third := dialWithoutData(t, rc.c, "hostA", rn, uKey, id)
	requireRefused(t, "a third self dial with two joined under a limit of four", third, "user_limit", "relayed_connections")
}

// pairWithAlias pairs dialer with target through targetRelay with the direct
// path blocked and returns the alias the dialer gave the target.
func pairWithAlias(t *testing.T, c *harness.Cluster, dialer, target *relayPeer, targetRelay *harness.RelayNode) string {
	t.Helper()
	undo := c.BlockPair(t, dialer.name, target.name)
	t.Cleanup(undo)
	pairing := target.sess.Call(t, "create_pairing_key", map[string]any{})
	pairing.MustOK(t)
	key, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(pairing.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	address := relayAddressIn(t, key.Addresses, targetRelay.Address())
	connect := dialer.sess.Call(t, "connect_broker", map[string]any{"address": address, "key": key.Key})
	connect.MustOK(t)
	out, err := harness.Decode[mcpserver.ConnectBrokerOut](string(connect.Structured))
	if err != nil {
		t.Fatalf("decoding connect_broker: %v", err)
	}
	harness.Eventually(t, harness.EventTimeout, "the link to "+out.Alias+" to be relayed", func() (bool, string) {
		return linkConnected(t, dialer.node, out.Alias), "the link is not connected"
	})
	return out.Alias
}
