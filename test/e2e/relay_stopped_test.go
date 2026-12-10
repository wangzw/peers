//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/netdial"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	rstRelayName = "r"
	rstRelayPort = 17444
)

// TestRelayStoppedPairing checks REQ-relay-057 and REQ-relay-058: a pairing
// through a relay the Broker has stopped using fails without opening a
// connection to it, names the relay and the stop's cause, and states both ways
// to resume; each resumption lets a new pairing succeed.
func TestRelayStoppedPairing(t *testing.T) {
	t.Parallel()

	t.Run("REQ-relay-057 replaced key resumes", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(2, 1))
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ca := c.CA(t)
		for _, name := range []string{"hostA", "hostB"} {
			c.TrustCA(t, name, ca.CertPEM())
		}
		relay.AddUser(t, "alice")
		goodKey, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 1)

		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		rstStartBroker(t, hostA, rstEntryConfig(relay.Entry(rstRelayName, goodKey, true)), rstEntryRelays(relay.Entry(rstRelayName, goodKey, true)))
		bad := harness.ConfigYAML(harness.FastTimers)
		badRelays := harness.RelayEntriesYAML(
			harness.RelayEntry{Name: rstRelayName, Address: relay.Address(), APIKey: rsUnissuedKey("a"), Register: true})
		rstStartBroker(t, hostB, bad, badRelays)
		rsWaitRegistered(t, relay, 1)

		opA := rstOperator(t, hostA)
		defer opA.End(t)
		opB := rstOperator(t, hostB)
		defer opB.End(t)

		rsWaitRelay(t, opB, rstRelayName, rsRegistrationFail, "relay rejected the API key")

		key := rstCreateKey(t, opA)
		address := rstRelayAddress(t, key)
		cnt := rstDialCounter(t, c, "hostB", relay.Address())
		before := cnt()
		rstPairFails(t, "case (a)", hostB, opB, address, key.Key, []string{
			relay.Address(), "relay rejected the API key", "relays.yaml", "restarts"})
		if after := cnt(); after != before {
			t.Fatalf("the Broker opened %d connections to the relay while stopped", after-before)
		}
		rstAssertNeitherLists(t, hostA, hostB)
		rsWaitRelay(t, opB, rstRelayName, rsRegistrationFail, "relay rejected the API key")

		// Replacing the key in the running Broker's configuration resumes it.
		hostB.WriteRelays(t, harness.RelayEntriesYAML(
			harness.RelayEntry{Name: rstRelayName, Address: relay.Address(), APIKey: goodKey, Register: true}))
		rsWaitRegistered(t, relay, 2)
		rsWaitState(t, opB, rstRelayName, rsRegistered)

		key = rstCreateKey(t, opA)
		r := opB.Call(t, "connect_broker", map[string]any{"address": rstRelayAddress(t, key), "key": key.Key})
		r.MustOK(t)
		rweWaitConnected(t, hostA, "hostB.peer")
		rweWaitConnected(t, hostB, "hostA.peer")
	})

	t.Run("REQ-relay-057 enabled user and restart resume", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(2, 1))
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ca := c.CA(t)
		for _, name := range []string{"hostA", "hostB"} {
			c.TrustCA(t, name, ca.CertPEM())
		}
		relay.AddUser(t, "bob")
		aKey, _ := relay.IssueKey(t, "bob")
		relay.AddUser(t, "alice")
		bKey, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 2)

		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		rstStartBroker(t, hostA, rstEntryConfig(relay.Entry(rstRelayName, aKey, true)), rstEntryRelays(relay.Entry(rstRelayName, aKey, true)))
		rstStartBroker(t, hostB, rstEntryConfig(relay.Entry(rstRelayName, bKey, true)), rstEntryRelays(relay.Entry(rstRelayName, bKey, true)))
		rsWaitRegistered(t, relay, 2)

		opA := rstOperator(t, hostA)
		defer opA.End(t)
		opB := rstOperator(t, hostB)
		defer opB.End(t)

		// Disabling alice, B's relay user, makes the relay refuse its key.
		rstRelayCommand(t, relay, "user", "disable", "alice")
		rsWaitRelay(t, opB, rstRelayName, rsRegistrationFail, "relay rejected the API key")
		key := rstCreateKey(t, opA)
		cnt := rstDialCounter(t, c, "hostB", relay.Address())
		before := cnt()
		rstPairFails(t, "case (a) disabled user", hostB, opB, rstRelayAddress(t, key), key.Key, []string{
			relay.Address(), "relay rejected the API key", "relays.yaml", "restarts"})
		if after := cnt(); after != before {
			t.Fatalf("the Broker opened %d connections to the relay while stopped", after-before)
		}
		rstAssertNeitherLists(t, hostA, hostB)
		rsWaitRelay(t, opB, rstRelayName, rsRegistrationFail, "relay rejected the API key")

		// Enabling the user and restarting the Broker with the unchanged entry
		// resumes it. A fresh key only synchronizes: the relay's key count shows
		// that it adopted the rewritten users file before the Broker restarts.
		// The Broker keeps the original key, so enabling the user alone is what
		// resumes it.
		rstRelayCommand(t, relay, "user", "enable", "alice")
		_, _ = relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 3)
		if code := hostB.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping the Broker exited %d", code)
		}
		rstStartBroker(t, hostB, rstEntryConfig(relay.Entry(rstRelayName, bKey, true)), rstEntryRelays(relay.Entry(rstRelayName, bKey, true)))
		opB = rstOperator(t, hostB)
		defer opB.End(t)
		rsWaitState(t, opB, rstRelayName, rsRegistered)

		key = rstCreateKey(t, opA)
		r := opB.Call(t, "connect_broker", map[string]any{"address": rstRelayAddress(t, key), "key": key.Key})
		r.MustOK(t)
		rweWaitConnected(t, hostA, "hostB.peer")
	})

	t.Run("REQ-relay-058 superseded registration resumes on restart", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(2, 1))
		ca := c.CA(t)
		leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net")}})
		if err != nil {
			t.Fatalf("issuing the faulty relay certificate: %v", err)
		}
		faulty := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
			Listen:  net.JoinHostPort(c.Addr("relay1", "net"), "39993"),
			CertPEM: leaf.CertPEM,
			KeyPEM:  leaf.KeyPEM,
		})
		for _, name := range []string{"hostA", "hostB"} {
			c.TrustCA(t, name, ca.CertPEM())
		}

		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		rstStartBroker(t, hostA, rstEntryConfig(harness.RelayEntry{Name: rstRelayName, Address: faulty.Addr(), APIKey: relayKeyOf("a"), Register: true}), rstEntryRelays(harness.RelayEntry{Name: rstRelayName, Address: faulty.Addr(), APIKey: relayKeyOf("a"), Register: true}))
		rstStartBroker(t, hostB, rstEntryConfig(harness.RelayEntry{Name: rstRelayName, Address: faulty.Addr(), APIKey: relayKeyOf("b"), Register: true}), rstEntryRelays(harness.RelayEntry{Name: rstRelayName, Address: faulty.Addr(), APIKey: relayKeyOf("b"), Register: true}))

		idB := rsRendezvousID(t, faulty.Addr(), rsIdentityFingerprint(t, hostB))
		idA := rsRendezvousID(t, faulty.Addr(), rsIdentityFingerprint(t, hostA))
		rweWaitRegistered(t, faulty, idA)
		rweWaitRegistered(t, faulty, idB)
		if !faulty.Supersede(t, idB) {
			t.Fatalf("the faulty relay has no registration %s to supersede", idB)
		}

		opA := rstOperator(t, hostA)
		defer opA.End(t)
		opB := rstOperator(t, hostB)
		defer opB.End(t)
		rsWaitRelay(t, opB, rstRelayName, rsRegistrationFail, "superseded by another registration under the same identity")

		key := rstCreateKey(t, opA)
		cnt := rstDialCounter(t, c, "hostB", faulty.Addr())
		before := cnt()
		rstPairFails(t, "case (b)", hostB, opB, rstRelayAddress(t, key), key.Key, []string{
			faulty.Addr(), "superseded by another registration under the same identity", "relays.yaml", "restarts"})
		if after := cnt(); after != before {
			t.Fatalf("the Broker opened %d connections to the relay while stopped", after-before)
		}
		rstAssertNeitherLists(t, hostA, hostB)
		rsWaitRelay(t, opB, rstRelayName, rsRegistrationFail, "superseded by another registration under the same identity")

		// Restarting the Broker registers again.
		if code := hostB.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping the Broker exited %d", code)
		}
		rstStartBroker(t, hostB, rstEntryConfig(harness.RelayEntry{Name: rstRelayName, Address: faulty.Addr(), APIKey: relayKeyOf("b"), Register: true}), rstEntryRelays(harness.RelayEntry{Name: rstRelayName, Address: faulty.Addr(), APIKey: relayKeyOf("b"), Register: true}))
		rweWaitRegistered(t, faulty, idB)
		opB = rstOperator(t, hostB)
		defer opB.End(t)
		rsWaitState(t, opB, rstRelayName, rsRegistered)

		key = rstCreateKey(t, opA)
		r := opB.Call(t, "connect_broker", map[string]any{"address": rstRelayAddress(t, key), "key": key.Key})
		r.MustOK(t)
		rweWaitConnected(t, hostA, "hostB.peer")
	})

	t.Run("REQ-relay-057 registration off replaced key resumes", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(3, 1))
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ca := c.CA(t)
		for _, name := range []string{"hostA", "hostB", "hostC"} {
			c.TrustCA(t, name, ca.CertPEM())
		}
		relay.AddUser(t, "alice")
		goodKey, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 1)

		hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
		// A and C register at the relay; B holds a key the relay never issued and
		// does not register.
		rstStartBroker(t, hostA, rstEntryConfig(relay.Entry(rstRelayName, goodKey, true)), rstEntryRelays(relay.Entry(rstRelayName, goodKey, true)))
		rstStartBroker(t, hostC, rstEntryConfig(relay.Entry(rstRelayName, goodKey, true)), rstEntryRelays(relay.Entry(rstRelayName, goodKey, true)))
		bad := harness.ConfigYAML(harness.FastTimers)
		badRelays := harness.RelayEntriesYAML(
			harness.RelayEntry{Name: rstRelayName, Address: relay.Address(), APIKey: rsUnissuedKey("c"), Register: false})
		startB := rstStartBroker(t, hostB, bad, badRelays)
		rsWaitRegistered(t, relay, 2)

		opA := rstOperator(t, hostA)
		defer opA.End(t)
		opB := rstOperator(t, hostB)
		defer opB.End(t)
		opC := rstOperator(t, hostC)
		defer opC.End(t)

		// Pair B with C directly, then block the direct path and cut the link so
		// B's next attempt reaches the relay and is refused for the key. C is the
		// peer that stops B dialing; A stays a fresh target, so the failed pairing
		// below is between two Brokers that never paired.
		keyC := rstCreateKey(t, opC)
		r := opB.Call(t, "connect_broker", map[string]any{"address": rstDirectAddress(t, keyC), "key": keyC.Key})
		r.MustOK(t)
		rweWaitConnected(t, hostC, "hostB.peer")
		rweWaitConnected(t, hostB, "hostC.peer")
		c.BlockPair(t, "hostB", "hostC")

		rsWaitRelay(t, opB, rstRelayName, rsRegistrationOff, "dialing through this relay has stopped: relay rejected the API key")
		key := rstCreateKey(t, opA)
		cnt := rstDialCounter(t, c, "hostB", relay.Address())
		before := cnt()
		rstPairFails(t, "case (c)", hostB, opB, rstRelayAddress(t, key), key.Key, []string{
			relay.Address(), "relay rejected the API key", "relays.yaml", "restarts"})
		if after := cnt(); after != before {
			t.Fatalf("the Broker opened %d connections to the relay while stopped", after-before)
		}
		rstAssertNeitherLists(t, hostA, hostB)
		rsWaitRelay(t, opB, rstRelayName, rsRegistrationOff, "dialing through this relay has stopped: relay rejected the API key")

		// Replacing the key while the Broker runs resumes dialing and re-establishes
		// the link to C through the relay; a new pairing with A then succeeds.
		hostB.WriteRelays(t, harness.RelayEntriesYAML(
			harness.RelayEntry{Name: rstRelayName, Address: relay.Address(), APIKey: goodKey, Register: false}))
		rweWaitConnected(t, hostC, "hostB.peer")
		rweWaitConnected(t, hostB, "hostC.peer")
		if !rstProcessAlive(t, hostB, startB.PID) {
			t.Fatalf("the Broker process %d is no longer running after only its configuration changed", startB.PID)
		}
		key = rstCreateKey(t, opA)
		r = opB.Call(t, "connect_broker", map[string]any{"address": rstRelayAddress(t, key), "key": key.Key})
		r.MustOK(t)
		rweWaitConnected(t, hostA, "hostB.peer")
		rweWaitConnected(t, hostB, "hostA.peer")
	})
}

// rstSlowReconnect widens the link's reconnect wait so the record's detail
// stays cleared after an entry change long enough to observe: the next dial
// through the relay is up to this far away, and only that dial's failure can
// set the detail again. Ten seconds leaves the recovery wait well inside the
// thirty-second event timeout.
const rstSlowReconnect = `link:
  reconnect_min: 10s
  reconnect_max: 10s
`

// TestRelayDialDetails checks REQ-broker-discovery-023 and -025: on a relay
// whose registration is off, the detail carries the latest dial failure in
// list_brokers and in the Relays table of peers service status, and changing
// the relay's entry clears it while the relay stays unreachable or its key
// stays invalid.
func TestRelayDialDetails(t *testing.T) {
	t.Parallel()

	t.Run("REQ-broker-discovery-023 latest dial failure", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(2, 1))
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ca := c.CA(t)
		for _, name := range []string{"hostA", "hostB"} {
			c.TrustCA(t, name, ca.CertPEM())
		}
		relay.AddUser(t, "alice")
		key, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 1)

		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		rstStartBroker(t, hostA, rstEntryConfig(relay.Entry(rstRelayName, key, true)), rstEntryRelays(relay.Entry(rstRelayName, key, true)))
		cfg := harness.ConfigYAML(harness.FastTimers, rstSlowReconnect)
		cfgRelays := harness.RelayEntriesYAML(
			harness.RelayEntry{Name: rstRelayName, Address: relay.Address(), APIKey: key, Register: false})
		rstStartBroker(t, hostB, cfg, cfgRelays)
		rsWaitRegistered(t, relay, 1)

		opA := rstOperator(t, hostA)
		defer opA.End(t)
		opB := rstOperator(t, hostB)
		defer opB.End(t)

		keyOut := rstCreateKey(t, opA)
		r := opB.Call(t, "connect_broker", map[string]any{"address": rstDirectAddress(t, keyOut), "key": keyOut.Key})
		r.MustOK(t)
		rweWaitConnected(t, hostB, "hostA.peer")
		// BlockPair cuts the direct link; with the relay blocked too, the next
		// attempt through it fails.
		c.BlockPair(t, "hostA", "hostB")
		undo := c.Block(t, "hostB", c.Addr("relay1", "net"))
		rsWaitRelay(t, opB, rstRelayName, rsRegistrationOff, "the latest dial through this relay failed")
		rsWaitRelay(t, opB, rstRelayName, rsRegistrationOff, "relay unreachable")
		rsWaitStatusRelay(t, hostB, rstRelayName, rsRegistrationOff, "the latest dial through this relay failed")
		rsWaitStatusRelay(t, hostB, rstRelayName, rsRegistrationOff, "relay unreachable")

		undo()
		rweWaitConnected(t, hostB, "hostA.peer")
		rstWaitDetailEmpty(t, opB, rstRelayName)
		rstWaitStatusDetailEmpty(t, hostB, rstRelayName)

		// The link is relayed now; blocking the relay and resetting every
		// connection to it makes the next attempt fail. Reset every connection
		// rather than picking one: the relayed link holds both a data connection
		// and a control connection, and the block resets an existing connection
		// at its next byte, so waiting for a single connection races the data
		// connection's own reset.
		undo = c.Block(t, "hostB", c.Addr("relay1", "net"))
		c.ResetConnsTo(t, "hostB", relay.Address())
		rsWaitRelay(t, opB, rstRelayName, rsRegistrationOff, "relay unreachable")
		rsWaitStatusRelay(t, hostB, rstRelayName, rsRegistrationOff, "relay unreachable")

		// Changing the entry clears the detail while registration stays off and R
		// is still unreachable, so a successful dial cannot be what clears it.
		newKey, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 2)
		hostB.WriteRelays(t, harness.RelayEntriesYAML(
			harness.RelayEntry{Name: rstRelayName, Address: relay.Address(), APIKey: newKey, Register: false}))
		rstWaitDetailEmpty(t, opB, rstRelayName)
		rstWaitStatusDetailEmpty(t, hostB, rstRelayName)
		undo()
		rweWaitConnected(t, hostB, "hostA.peer")
		rstWaitDetailEmpty(t, opB, rstRelayName)
		rstWaitStatusDetailEmpty(t, hostB, rstRelayName)
	})

	t.Run("REQ-broker-discovery-025 stopped dialing detail", func(t *testing.T) {
		t.Parallel()
		c := harness.Up(t, harness.TopoRelay(2, 1))
		relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
		ca := c.CA(t)
		for _, name := range []string{"hostA", "hostB"} {
			c.TrustCA(t, name, ca.CertPEM())
		}
		relay.AddUser(t, "alice")
		goodKey, _ := relay.IssueKey(t, "alice")
		otherKey, _ := relay.IssueKey(t, "alice")
		rsWaitKeys(t, relay, 2)

		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		rstStartBroker(t, hostA, rstEntryConfig(relay.Entry(rstRelayName, goodKey, true)), rstEntryRelays(relay.Entry(rstRelayName, goodKey, true)))
		rstStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, rstSlowReconnect), harness.RelayEntriesYAML(
			harness.RelayEntry{Name: rstRelayName, Address: relay.Address(), APIKey: rsUnissuedKey("d"), Register: false}))
		rsWaitRegistered(t, relay, 1)

		opA := rstOperator(t, hostA)
		defer opA.End(t)
		opB := rstOperator(t, hostB)
		defer opB.End(t)

		key := rstCreateKey(t, opA)
		r := opB.Call(t, "connect_broker", map[string]any{"address": rstDirectAddress(t, key), "key": key.Key})
		r.MustOK(t)
		rweWaitConnected(t, hostB, "hostA.peer")
		// BlockPair cuts the established direct link, so B's next attempt reaches
		// the relay and is refused for the key.
		c.BlockPair(t, "hostA", "hostB")

		rsWaitRelay(t, opB, rstRelayName, rsRegistrationOff, "dialing through this relay has stopped: relay rejected the API key")
		rsWaitStatusRelay(t, hostB, rstRelayName, rsRegistrationOff, "dialing through this relay has stopped: relay rejected the API key")

		// Change the entry to another key the relay accepts, keeping registration
		// off: the detail of R is empty after the change.
		hostB.WriteRelays(t, harness.RelayEntriesYAML(
			harness.RelayEntry{Name: rstRelayName, Address: relay.Address(), APIKey: otherKey, Register: false}))
		rstWaitDetailEmpty(t, opB, rstRelayName)
		rstWaitStatusDetailEmpty(t, hostB, rstRelayName)

		// A valid key then resumes dialing and re-establishes the link.
		hostB.WriteRelays(t, harness.RelayEntriesYAML(
			harness.RelayEntry{Name: rstRelayName, Address: relay.Address(), APIKey: goodKey, Register: false}))
		rweWaitConnected(t, hostB, "hostA.peer")
		rweWaitConnected(t, hostA, "hostB.peer")
		rstWaitDetailEmpty(t, opB, rstRelayName)
		rstWaitStatusDetailEmpty(t, hostB, rstRelayName)
	})
}

// rstEntryConfig renders one relay entry as a Broker configuration.
func rstEntryConfig(harness.RelayEntry) string {
	return harness.ConfigYAML(harness.FastTimers)
}

func rstEntryRelays(entry harness.RelayEntry) string {
	return harness.RelayEntriesYAML(entry)
}

// rstWaitDetailEmpty waits until list_brokers shows the named relay with an
// empty detail.
func rstWaitDetailEmpty(t *testing.T, session *harness.Session, name string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "relay "+name+" has no detail", func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, session, deadline)
		if err != nil {
			return false, err.Error()
		}
		for _, relay := range out.Relays {
			if relay.Name == name {
				return relay.Detail == "", "detail is " + relay.Detail
			}
		}
		return false, "the relay is not listed"
	})
}

// rstProcessAlive reports whether pid is a live process on the node.
func rstProcessAlive(t *testing.T, host *harness.Node, pid int) bool {
	t.Helper()
	res := host.Exec(t, []string{"kill", "-0", fmt.Sprint(pid)}, nil)
	return res.ExitCode == 0
}

func rstStartBroker(t *testing.T, host *harness.Node, config string, relays ...string) harness.BrokerStart {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: strings.Join(relays, "")})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	return start
}

func rstOperator(t *testing.T, host *harness.Node) *harness.Session {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

func rstCreateKey(t *testing.T, session *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := session.Call(t, "create_pairing_key", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func rstRelayAddress(t *testing.T, key mcpserver.CreatePairingKeyOut) string {
	t.Helper()
	for _, address := range key.Addresses {
		if strings.Contains(address, "relay://") {
			return address
		}
	}
	t.Fatalf("the pairing key shows no relay address: %v", key.Addresses)
	return ""
}

func rstDirectAddress(t *testing.T, key mcpserver.CreatePairingKeyOut) string {
	t.Helper()
	for _, address := range key.Addresses {
		if !strings.Contains(address, "relay://") {
			return address
		}
	}
	t.Fatalf("the pairing key shows no direct address: %v", key.Addresses)
	return ""
}

// rstPairFails runs one pairing through both surfaces, requiring relay_failed
// and every phrase.
func rstPairFails(t *testing.T, name string, host *harness.Node, session *harness.Session, address, key string, phrases []string) {
	t.Helper()
	tool := session.Call(t, "connect_broker", map[string]any{"address": address, "key": key})
	if !tool.IsError {
		t.Fatalf("%s: connect_broker succeeded: %s", name, tool.Text)
	}
	tool.MustCode(t, "relay_failed")
	for _, phrase := range phrases {
		if !strings.Contains(tool.Text, phrase) {
			t.Fatalf("%s: the tool result %q does not state %q", name, tool.Text, phrase)
		}
	}
	res := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "connect", address, "--key", key}, nil)
	if res.ExitCode == 0 {
		t.Fatalf("%s: peers broker connect succeeded: %s", name, res.Stdout)
	}
	combined := res.Stdout + res.Stderr
	if !strings.Contains(combined, "relay_failed") {
		t.Fatalf("%s: peers broker connect printed %q, want relay_failed", name, combined)
	}
	for _, phrase := range phrases {
		if !strings.Contains(combined, phrase) {
			t.Fatalf("%s: peers broker connect printed %q, want it to state %q", name, combined, phrase)
		}
	}
}

// rstDialCounter returns a reader of the product dial attempts from node to
// relayAddr (host:port) through the node's dial proxy. Install it once per case
// and read the same closure before and after the window; a reader made per read
// would record a new set of known dials and compare nothing.
func rstDialCounter(t *testing.T, c *harness.Cluster, nodeName, relayAddr string) func() int64 {
	t.Helper()
	return c.DialCounter(t, nodeName, relayAddr)
}

// rstWaitStatusDetailEmpty waits until the Relays table of peers service status
// shows the named relay with an empty detail. An empty cell is rendered as "-".
func rstWaitStatusDetailEmpty(t *testing.T, host *harness.Node, name string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "peers service status shows relay "+name+" with no detail", func() (bool, string) {
		relays, err := rsStatusRelays(t, host)
		if err != nil {
			return false, err.Error()
		}
		relay, ok := relays[name]
		if !ok {
			return false, "the relay is not in the Relays table"
		}
		return relay.Detail == "" || relay.Detail == "-", "detail is " + relay.Detail
	})
}

// rstAssertNeitherLists checks that neither Broker lists the other.
func rstAssertNeitherLists(t *testing.T, a, b *harness.Node) {
	t.Helper()
	bFP := rsIdentityFingerprint(t, b)
	aFP := rsIdentityFingerprint(t, a)
	if rstLists(t, a, bFP) {
		t.Fatalf("the acceptor lists the dialer after a pairing through a stopped relay")
	}
	if rstLists(t, b, aFP) {
		t.Fatalf("the dialer lists the acceptor after a pairing through a stopped relay")
	}
}

// rstLists reports whether the Broker's peer list holds fingerprint.
func rstLists(t *testing.T, host *harness.Node, fingerprint string) bool {
	t.Helper()
	resp, detail := host.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("listing Brokers: %s", detail.GetMessage())
	}
	for _, broker := range resp.GetBrokers() {
		if fmt.Sprintf("%x", broker.GetFingerprint()) == fingerprint {
			return true
		}
	}
	return false
}

func rstOneConn(t *testing.T, c *harness.Cluster, nodeName, remote string) harness.TCPConn {
	t.Helper()
	var conn harness.TCPConn
	harness.Eventually(t, harness.EventTimeout, "exactly one connection from "+nodeName, func() (bool, string) {
		conns := c.Conns(t, nodeName, remote)
		if len(conns) != 1 {
			return false, fmt.Sprintf("%d established connections", len(conns))
		}
		conn = conns[0]
		return true, ""
	})
	return conn
}

// rstDataConn returns the one open relay-data connection from node to remote.
// It reads the connection's purpose at the dial proxy, so an idle control
// connection to the same relay address does not count beside the data one.
func rstDataConn(t *testing.T, c *harness.Cluster, node, remote string) harness.TCPConn {
	t.Helper()
	dc := c.OneOpenConn(t, node, remote, string(netdial.PurposeRelayData))
	return harness.TCPConn{Local: dc.Local, Remote: dc.Remote}
}

func rstRelayCommand(t *testing.T, relay *harness.RelayNode, args ...string) {
	t.Helper()
	res := relay.Command(t, args...)
	if res.ExitCode != 0 {
		t.Fatalf("peers relay %v exited %d: %s%s", args, res.ExitCode, res.Stdout, res.Stderr)
	}
}
