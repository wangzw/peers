//go:build e2e

package relayreg

import (
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay024_RegistrationLimit checks that a Broker beyond its user's
// registration limit stays registering with the limit detail while another
// user registers and a dial between that user's Brokers is joined.
func TestREQRelay024_RegistrationLimit(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 4,
		Relays:  1,
		RelayConfig: map[string]string{"relay1": `user_limits:
  alice:
    registrations: 1
`},
	})
	rn := rc.relay(t, "relay1")
	rn.AddUser(t, "alice")
	first, _ := rn.IssueKey(t, "alice")
	second, _ := rn.IssueKey(t, "alice")
	rn.AddUser(t, "bob")
	bobKey, _ := rn.IssueKey(t, "bob")

	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", first, true))
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
	setRelayEntry(t, rc.broker(t, "hostB"), rn.Entry("home", second, true))
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registering", "relay refused: this relay user exceeded a limit: registrations (1)")

	// V is unaffected: two Brokers holding its keys register, and a dial
	// between them is joined.
	for _, node := range []string{"hostC", "hostD"} {
		setRelayEntry(t, rc.broker(t, node), rn.Entry("home", bobKey, true))
		waitRelayState(t, rc.broker(t, node), "home", "registered", "")
	}
	dialB := rc.peer(t, "hostC", "limit24c")
	targetB := rc.peer(t, "hostD", "limit24d")
	if failure := connectThroughRelay(t, rc.c, dialB, targetB, rn); failure != "" {
		t.Errorf("another user's dial failed: %s", failure)
	}
}

// TestREQRelay024_RelayedConnectionLimit checks that a user over its relayed
// connection limit is refused a new dial while another user is joined.
func TestREQRelay024_RelayedConnectionLimit(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 4,
		Relays:  1,
		RelayConfig: map[string]string{"relay1": `user_limits:
  alice:
    relayed_connections: 1
`},
	})
	rn := rc.relay(t, "relay1")
	for _, user := range []string{"alice", "bob"} {
		rn.AddUser(t, user)
	}
	aliceKey, _ := rn.IssueKey(t, "alice")
	bobKey, _ := rn.IssueKey(t, "bob")

	// One scripted relayed connection holds alice's single slot. Its target
	// authenticates as bob: a connection whose two sides are one relay user
	// counts twice against that user's limit (REQ-relay-094), so a self-dial
	// could not be held under a limit of one.
	dialID := openScriptedRegistered(t, rc.c, "hostA", rn, "limit24target", bobKey)
	openScriptedDial(t, rc.c, "hostA", rn, aliceKey, dialID)

	for _, node := range []string{"hostA", "hostB"} {
		setRelayEntry(t, rc.broker(t, node), rn.Entry("home", aliceKey, true))
		waitRelayState(t, rc.broker(t, node), "home", "registered", "")
	}
	for _, node := range []string{"hostC", "hostD"} {
		setRelayEntry(t, rc.broker(t, node), rn.Entry("home", bobKey, true))
		waitRelayState(t, rc.broker(t, node), "home", "registered", "")
	}

	dialA := rc.peer(t, "hostA", "limit24a")
	targetA := rc.peer(t, "hostB", "limit24b")
	if failure := connectThroughRelay(t, rc.c, dialA, targetA, rn); failure == "" {
		t.Fatalf("a dial under the over-limit user was joined")
	} else {
		if code, _, ok := harness.ToolError(failure); !ok || code != "relay_failed" {
			t.Errorf("the pairing failure has code %q, want relay_failed: %s", code, failure)
		}
		for _, want := range []string{"exceeded a limit", "relayed connections", "(1)"} {
			if !strings.Contains(failure, want) {
				t.Errorf("the pairing failure does not state %q: %s", want, failure)
			}
		}
	}

	dialB := rc.peer(t, "hostC", "limit24c")
	targetB := rc.peer(t, "hostD", "limit24d")
	if failure := connectThroughRelay(t, rc.c, dialB, targetB, rn); failure != "" {
		t.Errorf("another user's dial failed: %s", failure)
	}
}

// TestREQRelay024_AttemptsPerMinute checks that a user over its attempts limit
// is refused a dial while another user is unaffected. The user's quota is
// filled right before the dial, so the test does not depend on how long the
// setup takes against the relay's 60-second window.
func TestREQRelay024_AttemptsPerMinute(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 4,
		Relays:  1,
		RelayConfig: map[string]string{"relay1": `user_limits:
  alice:
    attempts_per_minute: 2
`},
	})
	rn := rc.relay(t, "relay1")
	rn.AddUser(t, "alice")
	rn.AddUser(t, "bob")
	aliceKey, _ := rn.IssueKey(t, "alice")
	bobKey, _ := rn.IssueKey(t, "bob")

	for _, node := range []string{"hostA", "hostB"} {
		setRelayEntry(t, rc.broker(t, node), rn.Entry("home", aliceKey, true))
		waitRelayState(t, rc.broker(t, node), "home", "registered", "")
	}
	// Another user and all four sessions are prepared before alice's quota is
	// consumed.
	for _, node := range []string{"hostC", "hostD"} {
		setRelayEntry(t, rc.broker(t, node), rn.Entry("home", bobKey, true))
		waitRelayState(t, rc.broker(t, node), "home", "registered", "")
	}
	dialA := rc.peer(t, "hostA", "attempts24a")
	targetA := rc.peer(t, "hostB", "attempts24b")
	dialB := rc.peer(t, "hostC", "attempts24c")
	targetB := rc.peer(t, "hostD", "attempts24d")

	// Two dials with alice's key right before the pairing. Each is admitted:
	// when her earlier registration attempts are still in the window a probe is
	// refused, and the test waits out the stated retry time and probes again so
	// that two admitted dials leave the window full.
	aliceID, err := relayaddr.ID(rn.Address(), brokerFingerprint(t, rc.broker(t, "hostA")))
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	for admitted := 0; admitted < 2; {
		probe := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
			Addr: rn.Address(), APIKey: aliceKey, DialID: aliceID, Timeout: harness.EventTimeout,
		})
		switch probe.Answer {
		case "ok":
			admitted++
		case "user_limit":
			wait := probe.RetryAfter
			if wait <= 0 {
				wait = time.Second
			}
			time.Sleep(wait)
		default:
			t.Fatalf("an alice probe answered %q, want ok or a user_limit refusal", probe.Answer)
		}
	}

	if failure := connectThroughRelay(t, rc.c, dialA, targetA, rn); failure == "" {
		t.Fatalf("a dial over the attempts limit was joined")
	} else {
		if code, _, ok := harness.ToolError(failure); !ok || code != "relay_failed" {
			t.Errorf("the pairing failure has code %q, want relay_failed: %s", code, failure)
		}
		for _, want := range []string{"exceeded a limit", "attempts per minute", "(2)"} {
			if !strings.Contains(failure, want) {
				t.Errorf("the pairing failure does not state %q: %s", want, failure)
			}
		}
	}

	if failure := connectThroughRelay(t, rc.c, dialB, targetB, rn); failure != "" {
		t.Errorf("another user's dial failed: %s", failure)
	}
}

// TestREQRelay024_DialsPerTargetPerMinute checks that a user over its limit on
// dials to one rendezvous id is refused while that id has nothing registered
// under it, and that another user is unaffected.
func TestREQRelay024_DialsPerTargetPerMinute(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 4,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob"}},
		RelayConfig: map[string]string{"relay1": `user_limits:
  alice:
    dials_per_target_per_minute: 2
`},
	})
	rn := rc.relay(t, "relay1")
	aliceKey := rc.key(t, "relay1", "alice")
	bobKey := rc.key(t, "relay1", "bob")

	for node, key := range map[string]string{"hostA": aliceKey, "hostB": bobKey, "hostC": bobKey, "hostD": bobKey} {
		setRelayEntry(t, rc.broker(t, node), rn.Entry("home", key, node != "hostA"))
	}
	for _, node := range []string{"hostB", "hostC", "hostD"} {
		waitRelayState(t, rc.broker(t, node), "home", "registered", "")
	}

	// Two dials to the target's rendezvous id fill alice's limit; the pairing
	// from alice's Broker is the third and is refused.
	id := relayaddrIDOf(t, rc, "hostB")
	for i := 0; i < 2; i++ {
		leg := dialWithoutData(t, rc.c, "hostA", rn, aliceKey, id)
		if leg.Answer.Kind != "dialed" && leg.Answer.Kind != "refused" {
			t.Fatalf("dial %d to the target answered %q (%s)", i+1, leg.Answer.Kind, leg.Answer.Reason)
		}
	}

	dialA := rc.peer(t, "hostA", "dial24a")
	targetB := rc.peer(t, "hostB", "dial24b")
	failure := connectThroughRelay(t, rc.c, dialA, targetB, rn)
	if failure == "" {
		t.Fatalf("a dial over the dials-to-one-rendezvous-id limit was joined")
	}
	if code, _, ok := harness.ToolError(failure); !ok || code != "relay_failed" {
		t.Errorf("the pairing failure has code %q, want relay_failed: %s", code, failure)
	}
	for _, want := range []string{"exceeded a limit", "dials to this target per minute", "(2)"} {
		if !strings.Contains(failure, want) {
			t.Errorf("the pairing failure does not state %q: %s", want, failure)
		}
	}

	// A dial to an id with nothing registered is refused the same way.
	unregistered := scriptedRendezvousID(t, rc.c, "hostA", "unregistered24", rn)
	for i := 0; i < 2; i++ {
		if leg := dialWithoutData(t, rc.c, "hostA", rn, aliceKey, unregistered); leg.Answer.Reason != "target_not_registered" {
			t.Fatalf("alice's dial %d to an unregistered id answered %q (%s), want target_not_registered", i+1, leg.Answer.Kind, leg.Answer.Reason)
		}
	}
	if leg := dialWithoutData(t, rc.c, "hostA", rn, aliceKey, unregistered); leg.Answer.Reason != "dial_rate_limited" {
		t.Errorf("alice's third dial to an unregistered id answered %q (%s), want dial_rate_limited", leg.Answer.Kind, leg.Answer.Reason)
	}

	// Another user's dial is joined.
	dialC := rc.peer(t, "hostC", "dial24c")
	targetD := rc.peer(t, "hostD", "dial24d")
	if failure := connectThroughRelay(t, rc.c, dialC, targetD, rn); failure != "" {
		t.Errorf("another user's dial failed: %s", failure)
	}
}

// relayaddrIDOf returns the rendezvous id of the Broker on node.
func relayaddrIDOf(t *testing.T, rc *relayCluster, node string) string {
	t.Helper()
	id, err := relayaddr.ID(rc.relay(t, "relay1").Address(), brokerFingerprint(t, rc.broker(t, node)))
	if err != nil {
		t.Fatalf("deriving the rendezvous id of %s: %v", node, err)
	}
	return id
}

// TestREQRelay054_PerUserOverride checks each per-user limit override: relay
// user U is held to its own smaller value while relay user V gets the value
// from the relay's limits block.
func TestREQRelay054_PerUserOverride(t *testing.T) {
	t.Parallel()
	t.Run("registrations", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			RelayConfig: map[string]string{"relay1": `limits:
  registrations: 2
user_limits:
  ureg:
    registrations: 1
`},
		})
		rn := rc.relay(t, "relay1")
		rn.AddUser(t, "ureg")
		rn.AddUser(t, "vreg")
		uFirst, _ := rn.IssueKey(t, "ureg")
		uSecond, _ := rn.IssueKey(t, "ureg")
		vFirst, _ := rn.IssueKey(t, "vreg")
		vSecond, _ := rn.IssueKey(t, "vreg")
		waitRelayAdopted(t, rn, 2, 4)

		setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", uFirst, true))
		waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
		setRelayEntry(t, rc.broker(t, "hostB"), rn.Entry("home", uSecond, true))
		waitRelayState(t, rc.broker(t, "hostB"), "home", "registering", "relay refused: this relay user exceeded a limit")

		if leg := openScriptedRegistration(t, rc.c, "hostA", rn, "vregone", vFirst); leg.Answer.Kind != "registered" {
			t.Fatalf("V's first registration answered %q (%s), want registered", leg.Answer.Kind, leg.Answer.Reason)
		}
		if leg := openScriptedRegistration(t, rc.c, "hostB", rn, "vregtwo", vSecond); leg.Answer.Kind != "registered" {
			t.Fatalf("V's second registration answered %q (%s), want registered", leg.Answer.Kind, leg.Answer.Reason)
		}
		leg := openScriptedRegistration(t, rc.c, "hostA", rn, "vregthree", vFirst)
		if leg.Answer.Kind != "refused" || leg.Answer.Reason != "user_limit" {
			t.Errorf("V's third registration answered %q (%s), want the global limit's refusal", leg.Answer.Kind, leg.Answer.Reason)
		}
	})

	t.Run("relayed connections", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			// The target user's own value keeps the per-target share (half of
			// it) above V's two joined dials, so they test V's global limit
			// rather than that share.
			RelayConfig: map[string]string{"relay1": `limits:
  relayed_connections: 2
user_limits:
  urel:
    relayed_connections: 1
  wtgt:
    relayed_connections: 8
`},
		})
		rn := rc.relay(t, "relay1")
		rn.AddUser(t, "urel")
		rn.AddUser(t, "vrel")
		rn.AddUser(t, "wtgt")
		uKey, _ := rn.IssueKey(t, "urel")
		vKey, _ := rn.IssueKey(t, "vrel")
		wKey, _ := rn.IssueKey(t, "wtgt")
		waitRelayAdopted(t, rn, 3, 3)

		// Both dials target a third relay user, so the target side charges
		// neither U nor V: a connection whose two sides are one relay user
		// counts twice against that user's limit (REQ-relay-094), and a target
		// of U or V would take a count from the side whose limit is under test.
		uID := scriptedRendezvousID(t, rc.c, "hostA", "ureltarget", rn)
		if leg := openScriptedRegistration(t, rc.c, "hostA", rn, "ureltarget", wKey); leg.Answer.Kind != "registered" {
			t.Fatalf("U's target registration answered %q (%s), want registered", leg.Answer.Kind, leg.Answer.Reason)
		}
		if leg := dialScripted(t, rc.c, "hostA", rn, uKey, uID); leg.Answer.Kind != "joined" {
			t.Fatalf("U's first dial answered %q (%s), want joined", leg.Answer.Kind, leg.Answer.Reason)
		}
		leg := dialScripted(t, rc.c, "hostA", rn, uKey, uID)
		if leg.Answer.Kind != "refused" || leg.Answer.Reason != "user_limit" {
			t.Errorf("U's second dial answered %q (%s), want its own limit's refusal", leg.Answer.Kind, leg.Answer.Reason)
		}

		vID := scriptedRendezvousID(t, rc.c, "hostA", "vreltarget", rn)
		if leg := openScriptedRegistration(t, rc.c, "hostA", rn, "vreltarget", wKey); leg.Answer.Kind != "registered" {
			t.Fatalf("V's target registration answered %q (%s), want registered", leg.Answer.Kind, leg.Answer.Reason)
		}
		for i := 1; i <= 2; i++ {
			if leg := dialScripted(t, rc.c, "hostA", rn, vKey, vID); leg.Answer.Kind != "joined" {
				t.Fatalf("V's dial %d answered %q (%s), want joined", i, leg.Answer.Kind, leg.Answer.Reason)
			}
		}
		leg = dialScripted(t, rc.c, "hostA", rn, vKey, vID)
		if leg.Answer.Kind != "refused" || leg.Answer.Reason != "user_limit" {
			t.Errorf("V's third dial answered %q (%s), want the global limit's refusal", leg.Answer.Kind, leg.Answer.Reason)
		}
	})

	t.Run("attempts per minute", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			RelayConfig: map[string]string{"relay1": `limits:
  attempts_per_minute: 2
user_limits:
  uatt:
    attempts_per_minute: 1
`},
		})
		rn := rc.relay(t, "relay1")
		rn.AddUser(t, "uatt")
		rn.AddUser(t, "vatt")
		uKey, _ := rn.IssueKey(t, "uatt")
		vKey, _ := rn.IssueKey(t, "vatt")
		waitRelayAdopted(t, rn, 2, 2)

		if leg := openScriptedRegistration(t, rc.c, "hostA", rn, "uattone", uKey); leg.Answer.Kind != "registered" {
			t.Fatalf("U's first attempt answered %q (%s), want registered", leg.Answer.Kind, leg.Answer.Reason)
		}
		leg := openScriptedRegistration(t, rc.c, "hostA", rn, "uatttwo", uKey)
		if leg.Answer.Kind != "refused" || leg.Answer.Reason != "user_limit" {
			t.Errorf("U's second attempt answered %q (%s), want its own limit's refusal", leg.Answer.Kind, leg.Answer.Reason)
		}

		for i, name := range []string{"vattone", "vatttwo"} {
			if leg := openScriptedRegistration(t, rc.c, "hostA", rn, name, vKey); leg.Answer.Kind != "registered" {
				t.Fatalf("V's attempt %d answered %q (%s), want registered", i+1, leg.Answer.Kind, leg.Answer.Reason)
			}
		}
		leg = openScriptedRegistration(t, rc.c, "hostA", rn, "vattthree", vKey)
		if leg.Answer.Kind != "refused" || leg.Answer.Reason != "user_limit" {
			t.Errorf("V's third attempt answered %q (%s), want the global limit's refusal", leg.Answer.Kind, leg.Answer.Reason)
		}
	})

	t.Run("control connections", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers:   2,
			Relays:    1,
			RelayMode: harness.RelayModeSelfSigned,
			RelayConfig: map[string]string{"relay1": `limits:
  control_connections: 3
user_limits:
  uctl:
    control_connections: 1
`},
		})
		rn := rc.relay(t, "relay1")
		rn.AddUser(t, "uctl")
		rn.AddUser(t, "vctl")
		uKey, _ := rn.IssueKey(t, "uctl")
		vKey, _ := rn.IssueKey(t, "vctl")
		waitRelayAdopted(t, rn, 2, 2)

		// keepOpenMe opens a control connection that sends one GET /v2/me and
		// stays open.
		keepOpenMe := func(key string) harness.RelayClientLeg {
			return rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
				Addr: rn.Address(), Kind: "request", Bound: harness.EventTimeout,
				Request: &harness.RelayClientRequest{Method: "GET", Path: "/v2/me", Header: authHeader(key), KeepOpen: true},
			})
		}
		if leg := keepOpenMe(uKey); leg.Answer.Kind != "answered" || leg.Answer.Status != 200 {
			t.Fatalf("U's first control connection answered %q (%s), want 200", leg.Answer.Kind, leg.Answer.Reason)
		}
		if leg := keepOpenMe(uKey); leg.Answer.Kind != "refused" || leg.Answer.Reason != "user_limit" || leg.Answer.Limit != "control_connections" {
			t.Errorf("U's second control connection answered %q (%s/%s), want its own limit's refusal", leg.Answer.Kind, leg.Answer.Reason, leg.Answer.Limit)
		}

		// V holds the global value of three.
		for i := 0; i < 3; i++ {
			if leg := keepOpenMe(vKey); leg.Answer.Kind != "answered" || leg.Answer.Status != 200 {
				t.Fatalf("V's control connection %d answered %q (%s), want 200", i+1, leg.Answer.Kind, leg.Answer.Reason)
			}
		}
		if leg := keepOpenMe(vKey); leg.Answer.Kind != "refused" || leg.Answer.Reason != "user_limit" || leg.Answer.Limit != "control_connections" {
			t.Errorf("V's fourth control connection answered %q (%s/%s), want the global limit's refusal", leg.Answer.Kind, leg.Answer.Reason, leg.Answer.Limit)
		}
	})

	t.Run("dials to one rendezvous id per minute", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			RelayConfig: map[string]string{"relay1": `limits:
  dials_per_target_per_minute: 3
user_limits:
  udial:
    dials_per_target_per_minute: 1
`},
		})
		rn := rc.relay(t, "relay1")
		rn.AddUser(t, "udial")
		rn.AddUser(t, "vdial")
		uKey, _ := rn.IssueKey(t, "udial")
		vKey, _ := rn.IssueKey(t, "vdial")
		waitRelayAdopted(t, rn, 2, 2)

		// Nothing is registered under the id; the rate is checked before the
		// registration is looked up.
		id := scriptedRendezvousID(t, rc.c, "hostA", "unregistered", rn)
		if leg := dialWithoutData(t, rc.c, "hostA", rn, uKey, id); leg.Answer.Reason != "target_not_registered" {
			t.Fatalf("U's first dial answered %q (%s), want target_not_registered", leg.Answer.Kind, leg.Answer.Reason)
		}
		if leg := dialWithoutData(t, rc.c, "hostA", rn, uKey, id); leg.Answer.Reason != "dial_rate_limited" {
			t.Errorf("U's second dial answered %q (%s), want its own limit's refusal", leg.Answer.Kind, leg.Answer.Reason)
		}

		for i := 0; i < 3; i++ {
			if leg := dialWithoutData(t, rc.c, "hostA", rn, vKey, id); leg.Answer.Reason != "target_not_registered" {
				t.Fatalf("V's dial %d answered %q (%s), want target_not_registered", i+1, leg.Answer.Kind, leg.Answer.Reason)
			}
		}
		if leg := dialWithoutData(t, rc.c, "hostA", rn, vKey, id); leg.Answer.Reason != "dial_rate_limited" {
			t.Errorf("V's fourth dial answered %q (%s), want the global limit's refusal", leg.Answer.Kind, leg.Answer.Reason)
		}
	})

	t.Run("bandwidth", func(t *testing.T) {
		const (
			globalRate   = 65536
			overrideRate = 8192
			window       = 2 * time.Second
		)
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			RelayConfig: map[string]string{"relay1": fmt.Sprintf(`limits:
  bandwidth: %d
user_limits:
  ubw:
    bandwidth: %d
`, globalRate, overrideRate)},
		})
		rn := rc.relay(t, "relay1")
		rn.AddUser(t, "ubw")
		rn.AddUser(t, "vbw")
		uKey, _ := rn.IssueKey(t, "ubw")
		vKey, _ := rn.IssueKey(t, "vbw")
		waitRelayAdopted(t, rn, 2, 2)

		measure := func(name, key string, limit int64) (int64, time.Duration) {
			t.Helper()
			id := scriptedRendezvousID(t, rc.c, "hostA", name+"target", rn)
			reg := openScriptedRegistration(t, rc.c, "hostA", rn, name+"target", key)
			if reg.Answer.Kind != "registered" {
				t.Fatalf("%s's target registration answered %q (%s), want registered", name, reg.Answer.Kind, reg.Answer.Reason)
			}
			dial := openScriptedDial(t, rc.c, "hostA", rn, key, id)
			accept := joinAcceptLeg(t, rc.c, "hostA", reg.Leg)
			started := time.Now()
			rc.c.RelayClientPump(t, "hostA", dial, harness.RelayClientPumpSpec{Duration: window})
			elapsed := time.Since(started)
			stats := rc.c.RelayClientStats(t, "hostA", accept)
			// The relay delivers at most limit x (elapsed + 2s) plus two
			// buffered 32 KiB copies; a user that got a larger limit, the
			// built-in default above all, delivers far more.
			if bound := limit*(int64(elapsed)+2*int64(time.Second))/int64(time.Second) + 64<<10; stats.BytesRead > bound {
				t.Errorf("%s received %d bytes in %s, more than %d at its limit %d", name, stats.BytesRead, elapsed, bound, limit)
			}
			return stats.BytesRead, elapsed
		}
		_, _ = measure("U", uKey, overrideRate)
		vBytes, vElapsed := measure("V", vKey, globalRate)
		// V must deliver more than a user held to U's smaller value could, or U's
		// value was applied to V.
		if bound := overrideRate*(int64(vElapsed)+2*int64(time.Second))/int64(time.Second) + 64<<10; vBytes <= bound {
			t.Errorf("V received %d bytes in %s, no more than %d; a user held to U's limit %d would deliver at most that",
				vBytes, vElapsed, bound, overrideRate)
		}
	})
}

// waitRelayAdopted waits until the relay's status record counts at least users
// users and keys keys, so a key just issued is accepted by the relay.
func waitRelayAdopted(t *testing.T, rn *harness.RelayNode, users, keys int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay to adopt its users and keys", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Users >= users && status.Keys >= keys, fmt.Sprintf("users = %d, keys = %d", status.Users, status.Keys)
	})
}

// openScriptedRegistration opens a scripted registration with name and key and
// returns the leg, whatever it answered.
func openScriptedRegistration(t *testing.T, c *harness.Cluster, node string, rn *harness.RelayNode, name, key string) harness.RelayClientLeg {
	t.Helper()
	return c.RelayClientOpen(t, node, harness.RelayClientLegSpec{
		Identity: name, Addr: rn.Address(), Kind: "register",
		APIKey: key, AutoAccept: true, Bound: harness.EventTimeout,
	})
}

// dialScripted opens a scripted dial with key to id and returns the leg,
// whatever it answered.
func dialScripted(t *testing.T, c *harness.Cluster, node string, rn *harness.RelayNode, key, id string) harness.RelayClientLeg {
	t.Helper()
	return c.RelayClientOpen(t, node, harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "dial", APIKey: key,
		DialID: id, Bound: harness.EventTimeout,
	})
}

// scriptedRendezvousID returns the rendezvous id of the scripted identity name
// at rn.
func scriptedRendezvousID(t *testing.T, c *harness.Cluster, node, name string, rn *harness.RelayNode) string {
	t.Helper()
	fpText := c.RelayClientIdentity(t, node, name)
	fpBytes, err := hex.DecodeString(fpText)
	if err != nil || len(fpBytes) != 32 {
		t.Fatalf("the identity fingerprint %q is not 32 hex bytes: %v", fpText, err)
	}
	var fp [32]byte
	copy(fp[:], fpBytes)
	id, err := relayaddr.ID(rn.Address(), fp)
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	return id
}

// joinAcceptLeg waits until the registration leg regLeg answered a join offer
// and returns the accept leg it opened.
func joinAcceptLeg(t *testing.T, c *harness.Cluster, node, regLeg string) string {
	t.Helper()
	var accept string
	harness.Eventually(t, harness.EventTimeout, "the join offer to be answered", func() (bool, string) {
		events := c.RelayClientEvents(t, node, regLeg)
		for _, event := range events.Events {
			if event.Kind == "dial" && event.AcceptLeg != "" && event.AcceptErr == "" {
				accept = event.AcceptLeg
				return true, ""
			}
		}
		return false, fmt.Sprintf("%d events", len(events.Events))
	})
	return accept
}

// openScriptedRegistered registers a scripted client under name with key and
// returns the rendezvous id it registered under.
func openScriptedRegistered(t *testing.T, c *harness.Cluster, node string, rn *harness.RelayNode, name, key string) string {
	t.Helper()
	id, _ := openScriptedRegisteredLeg(t, c, node, rn, name, key)
	return id
}

// openScriptedRegisteredLeg is openScriptedRegistered, also returning the
// registration leg.
func openScriptedRegisteredLeg(t *testing.T, c *harness.Cluster, node string, rn *harness.RelayNode, name, key string) (string, harness.RelayClientLeg) {
	t.Helper()
	fpText := c.RelayClientIdentity(t, node, name)
	fpBytes, err := hex.DecodeString(fpText)
	if err != nil || len(fpBytes) != 32 {
		t.Fatalf("the identity fingerprint %q is not 32 hex bytes: %v", fpText, err)
	}
	var fp [32]byte
	copy(fp[:], fpBytes)
	id, err := relayaddr.ID(rn.Address(), fp)
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	var leg harness.RelayClientLeg
	harness.Eventually(t, harness.EventTimeout, "the scripted registration to be accepted", func() (bool, string) {
		leg = c.RelayClientOpen(t, node, harness.RelayClientLegSpec{
			Identity: name, Addr: rn.Address(),
			Kind: "register", APIKey: key, AutoAccept: true, Bound: harness.EventTimeout,
		})
		return leg.Answer.Kind == "registered", leg.Answer.Kind + " " + leg.Answer.Reason
	})
	return id, leg
}

// openScriptedDial dials id with key from node and returns the joined leg.
func openScriptedDial(t *testing.T, c *harness.Cluster, node string, rn *harness.RelayNode, key, id string) string {
	t.Helper()
	leg := c.RelayClientOpen(t, node, harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "dial", APIKey: key,
		DialID: id, Bound: harness.EventTimeout,
	})
	if leg.Answer.Kind != "joined" {
		t.Fatalf("the scripted dial answered %q (%s), want joined", leg.Answer.Kind, leg.Answer.Reason)
	}
	return leg.Leg
}

// connectThroughRelay pairs dialer with target through rn with the direct path
// blocked and returns the failure text, or the empty string on success.
func connectThroughRelay(t *testing.T, c *harness.Cluster, dialer, target *relayPeer, rn *harness.RelayNode) string {
	t.Helper()
	undo := c.BlockPair(t, dialer.name, target.name)
	t.Cleanup(undo)
	pairing := target.sess.Call(t, "create_pairing_key", map[string]any{})
	pairing.MustOK(t)
	key, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(pairing.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	address := relayAddressIn(t, key.Addresses, rn.Address())
	result := dialer.sess.Call(t, "connect_broker", map[string]any{"address": address, "key": key.Key})
	if result.IsError {
		return result.Text
	}
	harness.Eventually(t, harness.EventTimeout, "the link to be relayed", func() (bool, string) {
		return linkConnected(t, dialer.node, relayedPeerAlias(t, dialer.node)), "the link is not connected"
	})
	return ""
}
