//go:build e2e

package e2e

import (
	"net"
	"regexp"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestRelayPairingKeyAndAddresses checks that a pairing key and its connection
// prompt show the Broker's relay addresses exactly as its advertised list does,
// whatever the relay state, and that a Broker that does not listen can generate
// a key only when it holds a relay registration.
func TestRelayPairingKeyAndAddresses(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(4, 2))
	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB", "hostC", "hostD"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay1.AddUser(t, "alice")
	key, _ := relay1.IssueKey(t, "alice")
	rsWaitKeys(t, relay1, 1)
	unreachable := net.JoinHostPort(c.Addr("relay2", "net"), "17444")

	noListen := "broker:\n  listen: \"\"\n"
	rstStartBroker(t, c.Node("hostA"), harness.ConfigYAML(harness.FastTimers, noListen, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay1.Address(), APIKey: key, Register: true})))
	rstStartBroker(t, c.Node("hostB"), harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay1.Address(), APIKey: key, Register: true})))
	rstStartBroker(t, c.Node("hostC"), harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: key, Register: true},
		harness.RelayEntry{Name: "r2", Address: unreachable, APIKey: key, Register: true})))
	rstStartBroker(t, c.Node("hostD"), harness.ConfigYAML(harness.FastTimers, noListen, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: unreachable, APIKey: key, Register: true})))

	// Wait for A's own registration: the relay's registration count alone would
	// be satisfied by B and C before A, which does not listen, registers.
	opA := rstOperator(t, c.Node("hostA"))
	defer opA.End(t)
	rsWaitState(t, opA, "r", rsRegistered)

	opB := rstOperator(t, c.Node("hostB"))
	defer opB.End(t)
	opC := rstOperator(t, c.Node("hostC"))
	defer opC.End(t)
	opD := rstOperator(t, c.Node("hostD"))
	defer opD.End(t)

	// Case 1: a Broker that does not listen and is registered shows its relay
	// address only, in the result and in the prompt.
	keyA := rstCreateKey(t, opA)
	if len(keyA.Addresses) != 1 || !strings.Contains(keyA.Addresses[0], "relay://"+relay1.Address()) {
		t.Fatalf("the listen-empty key addresses = %v, want only the relay address at %s", keyA.Addresses, relay1.Address())
	}
	if !strings.Contains(keyA.ConnectPrompt, "relay://"+relay1.Address()) {
		t.Fatalf("the connect prompt %q does not show the relay address at %s", keyA.ConnectPrompt, relay1.Address())
	}

	// The other host runs the prompt's peers broker connect command verbatim.
	command := rpConnectCommand(t, keyA.ConnectPrompt)
	res := c.Node("hostB").Exec(t, []string{"sh", "-c", command}, map[string]string{"PATH": "/usr/local/bin:/usr/bin:/bin"})
	if res.ExitCode != 0 {
		t.Fatalf("the prompt's command %q exited %d: %s%s", command, res.ExitCode, res.Stdout, res.Stderr)
	}
	rweWaitConnected(t, c.Node("hostA"), "hostB.peer")

	// Case 2: a listening Broker shows its direct addresses and its relay
	// address.
	keyB := rstCreateKey(t, opB)
	rpAssertDirectAndRelay(t, "the listening Broker", c.Node("hostB"), keyB, relay1.Address())

	// Case 3: a Broker set to register at two relays shows both relay addresses,
	// the second registering rather than registered.
	rsWaitState(t, opC, "r2", rsRegistering)
	keyC := rstCreateKey(t, opC)
	rpAssertDirectAndRelay(t, "the two-relay Broker", c.Node("hostC"), keyC, relay1.Address(), unreachable)

	// REQ-broker-pairing-041: after A loses its registration by making R
	// unreachable, generation fails as REQ-broker-pairing-036 specifies. A paired
	// and generated a key while registered; the state change under test is
	// registered to registering, not a Broker that never registered.
	undo := c.Block(t, "hostA", c.Addr("relay1", "net"))
	// End every connection from A to R; ss -K tolerates one that the blocked
	// path already ended, unlike a ResetConn of a connection read earlier.
	c.Root(t, "hostA", "ss", "-K", "dst", relay1.Address())
	rsWaitState(t, opA, "r", rsRegistering)
	r := opA.Call(t, "create_pairing_key", nil)
	if !r.IsError {
		t.Fatalf("the listen-empty Broker without a registration generated a key: %s", r.Text)
	}
	if !strings.Contains(r.Text, "neither listens") || !strings.Contains(r.Text, "relay registration") {
		t.Fatalf("the generation failure %q does not state that the Broker neither listens nor holds a relay registration", r.Text)
	}
	undo()

	// A Broker that never held a relay registration cannot generate a key either.
	r = opD.Call(t, "create_pairing_key", nil)
	if !r.IsError {
		t.Fatalf("the listen-empty Broker without a registration generated a key: %s", r.Text)
	}
	if !strings.Contains(r.Text, "neither listens") || !strings.Contains(r.Text, "relay registration") {
		t.Fatalf("the generation failure %q does not state that the Broker neither listens nor holds a relay registration", r.Text)
	}
}

// rpAssertDirectAndRelay checks the key addresses and prompt carry at least one
// direct address and, at each relayAddr, the relay address with the rendezvous
// id the Broker's fingerprint derives there. The id is what the connected pair
// used; matching only relay://host:port would accept any id.
func rpAssertDirectAndRelay(t *testing.T, name string, host *harness.Node, key mcpserver.CreatePairingKeyOut, relayAddrs ...string) {
	t.Helper()
	want := make([]string, 0, len(relayAddrs))
	for _, addr := range relayAddrs {
		want = append(want, rpRelayURL(t, host, addr))
	}
	joined := strings.Join(key.Addresses, "\n")
	keyURLs := rpRelayURLs(joined)
	if len(keyURLs) != len(want) {
		t.Fatalf("%s key addresses = %v, want exactly the relay addresses %v", name, key.Addresses, want)
	}
	for _, addr := range want {
		if !keyURLs[addr] {
			t.Fatalf("%s key addresses = %v, want %s", name, key.Addresses, addr)
		}
	}
	hasDirect := false
	for _, address := range key.Addresses {
		if !strings.Contains(address, "relay://") {
			hasDirect = true
		}
	}
	if !hasDirect {
		t.Fatalf("%s key addresses = %v, want a direct address too", name, key.Addresses)
	}
	promptURLs := rpRelayURLs(key.ConnectPrompt)
	if len(promptURLs) != len(want) {
		t.Fatalf("%s connect prompt %q, want exactly the relay addresses %v", name, key.ConnectPrompt, want)
	}
	for _, addr := range want {
		if !promptURLs[addr] {
			t.Fatalf("%s connect prompt %q does not show %s", name, key.ConnectPrompt, addr)
		}
	}
}

// rpRelayURLPattern matches one relay address inside a shown address or a
// prompt; the closing parenthesis, whitespace or quote ends it.
var rpRelayURLPattern = regexp.MustCompile(`relay://[^)\s'"]+`)

// rpRelayURLs returns the distinct relay addresses in text.
func rpRelayURLs(text string) map[string]bool {
	out := make(map[string]bool)
	for _, addr := range rpRelayURLPattern.FindAllString(text, -1) {
		out[addr] = true
	}
	return out
}

// rpRelayURL is the relay address of host at relayAddr, as its advertised list
// and pairing key show it: relay://host:port/<rendezvous id>.
func rpRelayURL(t *testing.T, host *harness.Node, relayAddr string) string {
	t.Helper()
	canonical, err := relayaddr.Canonical(relayAddr)
	if err != nil {
		t.Fatalf("canonical relay address %q: %v", relayAddr, err)
	}
	id := rsRendezvousID(t, canonical, rsIdentityFingerprint(t, host))
	return relayaddr.Format(canonical, id)
}

// rpConnectCommand returns the peers broker connect line of a connect prompt.
func rpConnectCommand(t *testing.T, prompt string) string {
	t.Helper()
	for _, line := range strings.Split(prompt, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "peers broker connect ") {
			return line
		}
	}
	t.Fatalf("the connect prompt %q has no peers broker connect command", prompt)
	return ""
}
