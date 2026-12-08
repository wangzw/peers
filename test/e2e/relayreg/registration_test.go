//go:build e2e

package relayreg

import (
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay081_RendezvousIDFormat checks that a registration and a dial that
// carry a rendezvous id outside the alphabet or the length are refused as
// malformed, that an id longer than the request body limit is refused as over
// that limit, and that the relay writes none of those values to its log.
func TestREQRelay081_RendezvousIDFormat(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		RelayConfig: map[string]string{"relay1": `log:
  level: debug
`},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")

	bad := []struct {
		name string
		id   string
		code string
	}{
		{"31 characters", strings.Repeat("a", 31), "bad_rendezvous_id"},
		{"33 characters", strings.Repeat("a", 33), "bad_rendezvous_id"},
		{"uppercase letters", strings.Repeat("A", 32), "bad_rendezvous_id"},
		{"a newline", strings.Repeat("a", 31) + "\n", "bad_rendezvous_id"},
		{"4 KiB", strings.Repeat("a", 4096), "request_too_large"},
	}
	for _, tc := range bad {
		reg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Identity: "fmt81", Addr: rn.Address(), Kind: "register", APIKey: key,
			ClaimedID: tc.id, Bound: harness.EventTimeout,
		})
		if reg.Answer.Kind != "refused" || reg.Answer.Reason != tc.code {
			t.Errorf("a registration with a rendezvous id of %s answered %q (%s), want refused %s",
				tc.name, reg.Answer.Kind, reg.Answer.Reason, tc.code)
		}
		dial := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "dial", APIKey: key, DialID: tc.id,
			NoData: true, Bound: harness.EventTimeout,
		})
		if dial.Answer.Kind != "refused" || dial.Answer.Reason != tc.code {
			t.Errorf("a dial with a rendezvous id of %s answered %q (%s), want refused %s",
				tc.name, dial.Answer.Kind, dial.Answer.Reason, tc.code)
		}
	}

	log := string(rn.Log(t))
	for _, tc := range bad {
		if strings.Contains(log, tc.id) {
			t.Errorf("the relay's debug log contains the refused rendezvous id of %s", tc.name)
		}
	}
}

// TestREQRelay082_RegistrationStatementBound checks that a registration is
// accepted only with a fresh nonce issued to its own relay user, the relay's
// canonical address and a canonical, non-small-order public key.
func TestREQRelay082_RegistrationStatementBound(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  2,
		Users: map[string][]string{
			"relay1": {"alice", "bob"},
			"relay2": {"alice"},
		},
	})
	rn1, rn2 := rc.relay(t, "relay1"), rc.relay(t, "relay2")
	keyA := rc.key(t, "relay1", "alice")
	keyB := rc.key(t, "relay1", "bob")

	recorded := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "r82record", Addr: rn1.Address(), Kind: "register", APIKey: keyA,
		RecordRegistration: true, Bound: harness.EventTimeout,
	})
	if recorded.Answer.Kind != "registered" {
		t.Fatalf("the recorded registration answered %q (%s), want registered", recorded.Answer.Kind, recorded.Answer.Reason)
	}
	body := rc.c.RelayClientRegistration(t, "hostA", recorded.Leg)
	if len(body) == 0 {
		t.Fatalf("the leg recorded no registration request")
	}
	recordedID := rcRendezvousID(t, rc.c, "hostA", "r82record", rn1.Address())

	// The same request at the same relay is refused for its used nonce, and the
	// recorded registration stays open and is not superseded.
	same := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn1.Address(), Kind: "replay", APIKey: keyA, Replay: body, Bound: harness.EventTimeout,
	})
	if same.Answer.Kind != "refused" || same.Answer.Reason != "nonce_invalid" {
		t.Errorf("replaying the registration at the same relay answered %q (%s), want refused nonce_invalid",
			same.Answer.Kind, same.Answer.Reason)
	}
	recordedEvents := rc.c.RelayClientEvents(t, "hostA", recorded.Leg)
	if recordedEvents.Closed {
		t.Errorf("the recorded registration closed after a replay of its request")
	}
	for _, event := range recordedEvents.Events {
		if event.Kind == "superseded" {
			t.Errorf("the recorded registration was superseded by a replay of its request")
		}
	}

	// The same request at another relay is refused for naming the first relay's
	// address, and gains no registration there.
	other := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn2.Address(), Kind: "replay", APIKey: rc.key(t, "relay2", "alice"), Replay: body, Bound: harness.EventTimeout,
	})
	if other.Answer.Kind != "refused" || other.Answer.Reason != "address_mismatch" {
		t.Errorf("replaying the registration at another relay answered %q (%s), want refused address_mismatch",
			other.Answer.Kind, other.Answer.Reason)
	}
	assertNoRegistration(t, rc.c, "hostA", rn2, rc.key(t, "relay2", "alice"), recordedID)

	// A nonce alice obtained, presented under bob's key, is refused.
	aliceNonce := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn1.Address(), Kind: "nonce", APIKey: keyA, Bound: harness.EventTimeout,
	})
	if aliceNonce.Answer.Nonce == "" {
		t.Fatalf("the nonce leg obtained no nonce: %q (%s)", aliceNonce.Answer.Kind, aliceNonce.Answer.Reason)
	}
	bobsID := rcRendezvousID(t, rc.c, "hostA", "r82bobsid", rn1.Address())
	crossUser := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "r82bobsid", Addr: rn1.Address(), Kind: "register", APIKey: keyB,
		Nonce: aliceNonce.Answer.Nonce, Bound: harness.EventTimeout,
	})
	if crossUser.Answer.Kind != "refused" || crossUser.Answer.Reason != "nonce_invalid" {
		t.Errorf("a registration with alice's nonce under bob's key answered %q (%s), want refused nonce_invalid",
			crossUser.Answer.Kind, crossUser.Answer.Reason)
	}
	assertNoRegistration(t, rc.c, "hostA", rn1, keyA, bobsID)

	// A nonce presented after its 30-second lifetime is refused.
	lateNonce := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn1.Address(), Kind: "nonce", APIKey: keyA, Bound: harness.EventTimeout,
	})
	if lateNonce.Answer.Nonce == "" {
		t.Fatalf("the nonce leg obtained no nonce: %q (%s)", lateNonce.Answer.Kind, lateNonce.Answer.Reason)
	}
	lateID := rcRendezvousID(t, rc.c, "hostA", "r82late", rn1.Address())
	time.Sleep(31 * time.Second)
	late := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "r82late", Addr: rn1.Address(), Kind: "register", APIKey: keyA,
		Nonce: lateNonce.Answer.Nonce, Bound: harness.EventTimeout,
	})
	if late.Answer.Kind != "refused" || late.Answer.Reason != "nonce_invalid" {
		t.Errorf("a registration with a 30-second-old nonce answered %q (%s), want refused nonce_invalid",
			late.Answer.Kind, late.Answer.Reason)
	}
	assertNoRegistration(t, rc.c, "hostA", rn1, keyA, lateID)

	// A small-order public key and a non-canonical encoding are refused by the
	// public-key check, which reports the "public_key" detail.
	smallOrder := make([]byte, 32)
	smallOrder[0] = 0x01 // the Ed25519 identity point, a point of small order
	smallID := rcRendezvousID(t, rc.c, "hostA", "r82small", rn1.Address())
	small := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "r82small", Addr: rn1.Address(), Kind: "register", APIKey: keyA,
		PublicKey: smallOrder, Bound: harness.EventTimeout,
	})
	if small.Answer.Kind != "refused" || small.Answer.Reason != "bad_registration" || small.Answer.Detail != "public_key" {
		t.Errorf("a registration with a small-order public key answered %q (%s) detail %q, want refused bad_registration detail public_key",
			small.Answer.Kind, small.Answer.Reason, small.Answer.Detail)
	}
	assertNoRegistration(t, rc.c, "hostA", rn1, keyA, smallID)

	nonCanonical := make([]byte, 32)
	for i := range nonCanonical {
		nonCanonical[i] = 0xff
	}
	nonCanonicalID := rcRendezvousID(t, rc.c, "hostA", "r82noncanon", rn1.Address())
	noncanon := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "r82noncanon", Addr: rn1.Address(), Kind: "register", APIKey: keyA,
		PublicKey: nonCanonical, Bound: harness.EventTimeout,
	})
	if noncanon.Answer.Kind != "refused" || noncanon.Answer.Reason != "bad_registration" || noncanon.Answer.Detail != "public_key" {
		t.Errorf("a registration with a non-canonical public key answered %q (%s) detail %q, want refused bad_registration detail public_key",
			noncanon.Answer.Kind, noncanon.Answer.Reason, noncanon.Answer.Detail)
	}
	assertNoRegistration(t, rc.c, "hostA", rn1, keyA, nonCanonicalID)
}

// TestREQRelay083_DialerTag checks that the target's dial notifications carry an
// opaque dialer tag that is stable across dials and a relay restart, differs for
// another dialer or another target, and names no relay user.
func TestREQRelay083_DialerTag(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob", "carol", "dave"}},
		// A dial waits for the target to accept, so a generous accept timeout
		// keeps a busy machine from failing the scenario before the tag checks.
		RelayConfig: map[string]string{"relay1": "relay:\n  accept_timeout: 30s\n"},
	})
	rn := rc.relay(t, "relay1")
	keys := map[string]string{
		"alice": rc.key(t, "relay1", "alice"),
		"bob":   rc.key(t, "relay1", "bob"),
		"carol": rc.key(t, "relay1", "carol"),
		"dave":  rc.key(t, "relay1", "dave"),
	}
	idT := rcRendezvousID(t, rc.c, "hostA", "tagT", rn.Address())
	idX := rcRendezvousID(t, rc.c, "hostA", "tagX", rn.Address())

	register := func(identity, user string) harness.RelayClientLeg {
		leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Identity: identity, Addr: rn.Address(), Kind: "register", APIKey: keys[user],
			AutoAccept: true, Bound: harness.EventTimeout,
		})
		if leg.Answer.Kind != "registered" {
			t.Fatalf("the registration of %s answered %q (%s), want registered", identity, leg.Answer.Kind, leg.Answer.Reason)
		}
		return leg
	}
	target := register("tagT", "alice")
	x := register("tagX", "bob")

	dial := func(dialer, id string) {
		leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "dial", APIKey: keys[dialer], DialID: id,
			NoData: true, Bound: harness.EventTimeout,
		})
		if leg.Answer.Kind != "dialed" {
			t.Fatalf("the dial of %s to %s answered %q (%s), want dialed", dialer, id, leg.Answer.Kind, leg.Answer.Reason)
		}
	}

	dial("carol", idT)
	first := waitDialTag(t, rc.c, "hostA", target.Leg, 1)
	dial("carol", idT)
	second := waitDialTag(t, rc.c, "hostA", target.Leg, 2)
	if first != second {
		t.Errorf("two dials from one relay user carry tags %q and %q, want one", first, second)
	}

	// The tag survives a relay restart: the registrations are re-established
	// under the same identities, so their rendezvous ids are unchanged.
	rn.Restart(t)
	target = register("tagT", "alice")
	x = register("tagX", "bob")
	dial("carol", idT)
	afterRestart := waitDialTag(t, rc.c, "hostA", target.Leg, 1)
	if afterRestart != first {
		t.Errorf("the dialer tag across a relay restart is %q, want %q", afterRestart, first)
	}

	dial("dave", idT)
	otherDialer := waitDialTag(t, rc.c, "hostA", target.Leg, 2)
	if otherDialer == first {
		t.Errorf("a dial from another relay user carries the same tag %q", otherDialer)
	}

	dial("carol", idX)
	otherTarget := waitDialTag(t, rc.c, "hostA", x.Leg, 1)
	if otherTarget == first {
		t.Errorf("a dial to another relay user's registration carries the same tag %q", otherTarget)
	}

	for _, tag := range []string{first, otherDialer, otherTarget} {
		for user := range keys {
			if strings.Contains(tag, user) {
				t.Errorf("the dialer tag %q names the relay user %q", tag, user)
			}
		}
	}
}

// TestREQRelay084_TimingIsolation checks that a dialer's pending dials that reach
// their timeouts never end another relay user's registration, and that a dial
// from a third relay user joins the target meanwhile.
func TestREQRelay084_TimingIsolation(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob", "carol"}},
		RelayConfig: map[string]string{"relay1": `relay:
  accept_timeout: 2s
  pair_timeout: 1s
`},
	})
	rn := rc.relay(t, "relay1")
	targetKey := rc.key(t, "relay1", "alice")
	uKey := rc.key(t, "relay1", "bob")
	wKey := rc.key(t, "relay1", "carol")
	idV := rcRendezvousID(t, rc.c, "hostA", "isoV", rn.Address())

	v := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "isoV", Addr: rn.Address(), Kind: "register", APIKey: targetKey,
		AutoAccept: true, Bound: harness.EventTimeout,
	})
	if v.Answer.Kind != "registered" {
		t.Fatalf("the target's registration answered %q (%s), want registered", v.Answer.Kind, v.Answer.Reason)
	}

	for i := 1; i <= 3; i++ {
		// U dials without opening its data connection, so the dial reaches its
		// pair timeout while the target keeps its registration.
		pending := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "dial", APIKey: uKey, DialID: idV,
			NoData: true, Bound: harness.EventTimeout,
		})
		if pending.Answer.Kind != "dialed" {
			t.Fatalf("U's pending dial %d answered %q (%s), want dialed", i-1, pending.Answer.Kind, pending.Answer.Reason)
		}

		// W dials the same registration and opens its data connection, so the two
		// join while U's dial is still pending or timing out.
		joined := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
			Addr: rn.Address(), Kind: "dial", APIKey: wKey, DialID: idV,
			Bound: harness.EventTimeout,
		})
		if joined.Answer.Kind != "joined" {
			t.Errorf("W's dial %d answered %q (%s), want joined", i-1, joined.Answer.Kind, joined.Answer.Reason)
		}
		rc.c.RelayClientClose(t, "hostA", joined.Leg)

		// The dialer's pending dial reaches pair_timeout, observed in the log.
		harness.Eventually(t, harness.EventTimeout, "U's dial to reach pair_timeout", func() (bool, string) {
			return strings.Count(string(rn.Log(t)), `"pair_timeout"`) >= i, "fewer pair_timeout outcomes in the log"
		})
	}

	events := rc.c.RelayClientEvents(t, "hostA", v.Leg)
	if events.Closed {
		t.Errorf("the target's registration closed while another relay user's dials timed out")
	}
	for _, event := range events.Events {
		if event.Kind == "superseded" {
			t.Errorf("the target's registration was superseded while another relay user's dials timed out")
		}
	}
	status, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record")
	}
	found := false
	for _, usage := range status.Usage {
		if usage.User == "alice" {
			found = true
			if usage.Registrations != 1 {
				t.Errorf("alice's registrations are %d, want 1 (the target did not register again)", usage.Registrations)
			}
		}
	}
	if !found {
		t.Errorf("the status record has no usage entry for alice")
	}
}

// rcRendezvousID derives the rendezvous id of the named scripted identity at the
// relay address, creating the identity if it does not exist yet.
func rcRendezvousID(t testing.TB, c *harness.Cluster, node, identity, relayAddr string) string {
	t.Helper()
	raw, err := hex.DecodeString(c.RelayClientIdentity(t, node, identity))
	if err != nil || len(raw) != 32 {
		t.Fatalf("the identity fingerprint of %s is not 32 hex bytes: %v", identity, err)
	}
	var fp [32]byte
	copy(fp[:], raw)
	id, err := relayaddr.ID(relayAddr, fp)
	if err != nil {
		t.Fatalf("deriving the rendezvous id of %s: %v", identity, err)
	}
	return id
}

// waitDialTag waits until the leg has received want dial notifications and
// returns the dialer tag of the latest one.
func waitDialTag(t *testing.T, c *harness.Cluster, node, leg string, want int) string {
	t.Helper()
	var tag string
	harness.Eventually(t, harness.EventTimeout, "the target to receive the dial notification", func() (bool, string) {
		events := c.RelayClientEvents(t, node, leg)
		var dials []harness.RelayClientEvent
		for _, event := range events.Events {
			if event.Kind == "dial" {
				dials = append(dials, event)
			}
		}
		if len(dials) < want {
			return false, "fewer dial notifications arrived"
		}
		tag = dials[want-1].DialerTag
		return tag != "", "the latest dial notification carries no dialer tag"
	})
	return tag
}

// assertNoRegistration checks that a dial naming id is refused as not registered,
// so the refused registration gained no registration at the relay.
func assertNoRegistration(t *testing.T, c *harness.Cluster, node string, rn *harness.RelayNode, key, id string) {
	t.Helper()
	probe := c.ProbeRelay(t, node, harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: id, Timeout: harness.EventTimeout,
	})
	if probe.Answer != "target_not_registered" {
		t.Errorf("a dial naming the refused registration %s answered %q, want target_not_registered",
			id, probe.Answer)
	}
}
