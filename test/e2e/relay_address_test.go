//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// The relay's canonical address in this test is the relay node's own name on
// the test network with the gateway's port. The acceptance of REQ-relay-080
// spells it relay.example.test:443, but the test network resolves only the
// node's Compose name, and the second half of the requirement registers through
// the canonical spelling, so the test uses a name the network resolves. What
// the case needs is a spelling that differs from the entry's first one, which
// is the node's IP.
const (
	rcaCanonical = "relay1:17444"
	// rcaRelayName is the entry name in the Broker's configuration.
	rcaRelayName = "r"
	// rcaNoRegistrationWindow is how long the test watches that the relay holds
	// no live registration while the addresses differ. It is a fixed window, not
	// a product timer: no product timer governs the stop after an address
	// mismatch, and the window only needs to outlast a few probe intervals.
	rcaNoRegistrationWindow = 2 * time.Second
)

// TestRelayCanonicalAddress checks the acceptance of REQ-relay-080: a relay
// whose canonical address differs from the address in the Broker's entry leaves
// the entry at registration failed with a detail naming both addresses and
// stating that they must match, and changing the entry to the canonical address
// in the configuration file registers the Broker without a restart, with the
// relay address at that relay naming the canonical spelling.
func TestRelayCanonicalAddress(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	c.TrustCA(t, "hostA", ca.CertPEM())

	// The relay states the canonical name but listens on the gateway at the
	// node's address, so the first entry reaches it under another spelling.
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{Address: rcaCanonical})
	if got := relay.Address(); got != rcaCanonical {
		t.Fatalf("the relay states its address as %q, want %q", got, rcaCanonical)
	}
	relay.AddUser(t, "alice")
	key, _ := rcaIssueKey(t, relay, "alice")
	rsWaitKeys(t, relay, 1)

	entryAddress := net.JoinHostPort(c.Addr("relay1", "net"), "17444")
	hostA := c.Node("hostA")
	config := harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rcaRelayName, Address: entryAddress, APIKey: key, Register: true},
	))
	rpfStartBroker(t, hostA, config)
	op := rpfOperator(t, hostA)
	defer op.End(t)

	// The relay state is registration failed, and the detail names the address
	// the relay states and the address the entry names.
	rsWaitRelay(t, op, rcaRelayName, rsRegistrationFail, entryAddress)
	detail := rcaRelayDetail(t, op, rcaRelayName)
	for _, phrase := range []string{entryAddress, rcaCanonical, "must match"} {
		if !strings.Contains(detail, phrase) {
			t.Fatalf("the relay detail %q does not state %q", detail, phrase)
		}
	}
	// The acceptance suggests peers config relay change only where the detail
	// also says that the address is the one the relay states for itself and
	// tells the reader to check it first. The sentence is the one proposal 3
	// section 11 quotes: "the relay states that its address is <canonical>; ...
	// check that <canonical> is the relay you intend, and only then change the
	// entry with peers config relay change <name> --address <canonical>".
	if strings.Contains(detail, "peers config relay change") {
		for _, phrase := range []string{"the relay states", "check that"} {
			if !strings.Contains(detail, phrase) {
				t.Fatalf("the relay detail suggests peers config relay change without stating %q: %q", phrase, detail)
			}
		}
	}

	// No further registration attempt reaches the relay while the addresses
	// differ: the gateway's count of POST /v2/registrations request lines does
	// not change over the window.
	attempts := rcaRegistrationRequests(t, relay)
	harness.Consistently(t, rcaNoRegistrationWindow, "the relay receives no further registration attempt", func() (bool, string) {
		got := rcaRegistrationRequests(t, relay)
		return got == attempts, fmt.Sprintf("%d registration requests, want %d", got, attempts)
	})

	// Change the entry's address to the canonical spelling in the configuration
	// file: the Broker registers without a restart.
	pid := hostA.BrokerPID(t)
	hostA.WriteConfig(t, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rcaRelayName, Address: rcaCanonical, APIKey: key, Register: true},
	)))
	rsWaitState(t, op, rcaRelayName, rsRegistered)
	rsWaitRegistered(t, relay, 1)
	if got := hostA.BrokerPID(t); got != pid {
		t.Fatalf("the Broker process id changed from %d to %d across the configuration change", pid, got)
	}
	if got := relay.Address(); got != rcaCanonical {
		t.Fatalf("the relay states its address as %q, want %q", got, rcaCanonical)
	}

	// The Broker's relay address at the relay names the canonical spelling: the
	// address a pairing key shows at that relay is derived at relay1:17444.
	pairing := rpfCreateKey(t, op)
	want := "relay://" + rcaCanonical + "/"
	found := false
	for _, address := range pairing.Addresses {
		if strings.Contains(address, want) {
			found = true
		}
	}
	if !found {
		t.Fatalf("the pairing key shows no address at %s: %v", rcaCanonical, pairing.Addresses)
	}
}

// rcaRegistrationRequests counts the POST /v2/registrations request lines the
// relay's gateway read.
func rcaRegistrationRequests(t *testing.T, relay *harness.RelayNode) int {
	t.Helper()
	prefix := "POST /v2/registrations "
	n := 0
	for _, line := range relay.Gateway().RequestLines(t) {
		if strings.HasPrefix(line, prefix) {
			n++
		}
	}
	return n
}

// rcaIssueKey issues a relay API key with peers relay key issue and returns the
// key and its id. It does not use RelayNode.IssueKey because that helper probes
// the relay at its canonical address from the relay node, and a canonical name
// need not resolve there; the command itself waits until the running relay has
// adopted the key.
func rcaIssueKey(t *testing.T, relay *harness.RelayNode, user string) (key, id string) {
	t.Helper()
	res := relay.Command(t, "key", "issue", user)
	if res.ExitCode != 0 {
		t.Fatalf("peers relay key issue %s exited %d: %s%s", user, res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, line := range strings.Split(res.Stdout, "\n") {
		line = strings.TrimSpace(line)
		if rest, ok := strings.CutPrefix(line, "Issued relay API key "); ok {
			id, _, _ = strings.Cut(rest, " ")
			continue
		}
		if strings.HasPrefix(line, "prk_") {
			key = line
		}
	}
	if key == "" || id == "" {
		t.Fatalf("peers relay key issue %s printed no key and id: %q", user, res.Stdout)
	}
	return key, id
}

// rcaRelayDetail returns the detail list_brokers reports for the named relay.
func rcaRelayDetail(t *testing.T, session *harness.Session, name string) string {
	t.Helper()
	r := session.Call(t, "list_brokers", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding list_brokers: %v", err)
	}
	for _, relay := range out.Relays {
		if relay.Name == name {
			return relay.Detail
		}
	}
	t.Fatalf("list_brokers does not list the relay %s", name)
	return ""
}
