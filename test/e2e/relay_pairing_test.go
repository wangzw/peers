//go:build e2e

package e2e

import (
	"net"
	"regexp"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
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
	rstStartBroker(t, c.Node("hostA"), harness.ConfigYAML(harness.FastTimers, noListen), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay1.Address(), APIKey: key, Register: true}))
	rstStartBroker(t, c.Node("hostB"), harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay1.Address(), APIKey: key, Register: true}))
	rstStartBroker(t, c.Node("hostC"), harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: key, Register: true},
		harness.RelayEntry{Name: "r2", Address: unreachable, APIKey: key, Register: true}))
	rstStartBroker(t, c.Node("hostD"), harness.ConfigYAML(harness.FastTimers, noListen), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: unreachable, APIKey: key, Register: true}))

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
	// Reset every connection from A to R through the dial proxy; like ss -K, it
	// succeeds when the block already ended one.
	c.ResetConnsTo(t, "hostA", relay1.Address())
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

// TestRelayAddressFirstInPrompt checks that a Broker that listens but whose only
// direct address is a private address or a local name shows its relay address
// first in create_pairing_key, in the connect prompt and in peers key create,
// and keeps the direct address first when it is directly reachable
// (REQ-broker-pairing-065).
func TestRelayAddressFirstInPrompt(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	ca := c.CA(t)
	c.TrustCA(t, "hostA", ca.CertPEM())
	relay1.AddUser(t, "alice")
	key, _ := relay1.IssueKey(t, "alice")
	rsWaitKeys(t, relay1, 1)

	rstStartBroker(t, c.Node("hostA"), harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay1.Address(), APIKey: key, Register: true}))
	opA := rstOperator(t, c.Node("hostA"))
	defer opA.End(t)
	rsWaitState(t, opA, "r", rsRegistered)

	relayURL := rpRelayURL(t, c.Node("hostA"), relay1.Address())
	states := []struct {
		name       string
		advertise  string
		direct     string
		relayFirst bool
	}{
		{"a 10.0.0.0/8 direct address", "10.0.0.5", "10.0.0.5:17443", true},
		{"a .local direct address", "host1.local", "host1.local:17443", true},
		{"a non-local direct address", "host1.example.test", "host1.example.test:17443", false},
	}
	for _, state := range states {
		ctSetConfig(t, opA, "broker.advertise", state.advertise).MustOK(t)
		ctWaitConfigValue(t, c.Node("hostA"), "broker.advertise", state.advertise, harness.EventTimeout)

		key := rstCreateKey(t, opA)
		rpAssertAddressOrder(t, "create_pairing_key with "+state.name, key.Addresses, relayURL, state.direct, state.relayFirst)
		rpAssertCommandFirst(t, "the connect prompt with "+state.name, key.Addresses, key.ConnectPrompt)
		t.Logf("%s: shown_addresses = %v", state.name, key.Addresses)
		t.Logf("%s: connect_prompt command = %q", state.name, rpConnectCommand(t, key.ConnectPrompt))

		cliAddresses, cliCommand := rpKeyCreate(t, c.Node("hostA"))
		if len(cliAddresses) != len(key.Addresses) {
			t.Fatalf("peers key create with %s printed %v, want the shown_addresses %v", state.name, cliAddresses, key.Addresses)
		}
		for i := range cliAddresses {
			if cliAddresses[i] != key.Addresses[i] {
				t.Fatalf("peers key create with %s printed %v, want the shown_addresses %v", state.name, cliAddresses, key.Addresses)
			}
		}
		rpAssertCommandFirst(t, "the peers key create prompt with "+state.name, cliAddresses, cliCommand)
		t.Logf("%s: peers key create addresses = %v; command = %q", state.name, cliAddresses, cliCommand)
	}
}

// rpAssertAddressOrder checks that addresses carries relayURL first and direct
// after it when relayFirst is set, and direct first and relayURL after it
// otherwise.
func rpAssertAddressOrder(t *testing.T, name string, addresses []string, relayURL, direct string, relayFirst bool) {
	t.Helper()
	if len(addresses) < 2 {
		t.Fatalf("%s: shown addresses = %v, want the relay address and a direct address", name, addresses)
	}
	if relayFirst {
		if !strings.Contains(addresses[0], relayURL) || !strings.Contains(addresses[1], direct) {
			t.Fatalf("%s: shown addresses = %v, want the relay address %s first and %s after it", name, addresses, relayURL, direct)
		}
		return
	}
	if !strings.Contains(addresses[0], direct) || !strings.Contains(addresses[1], relayURL) {
		t.Fatalf("%s: shown addresses = %v, want the direct address %s first and the relay address %s after it", name, addresses, direct, relayURL)
	}
}

// rpAssertCommandFirst checks that command names the first shown address.
func rpAssertCommandFirst(t *testing.T, name string, addresses []string, command string) {
	t.Helper()
	if len(addresses) == 0 {
		t.Fatalf("%s: no shown address", name)
	}
	if !strings.Contains(command, addresses[0]) {
		t.Fatalf("%s: command %q does not name the first shown address %q", name, command, addresses[0])
	}
}

// rpKeyCreate runs peers key create on host and returns the address lines it
// printed and the peers broker connect line of its prompt.
func rpKeyCreate(t *testing.T, host *harness.Node) (addresses []string, command string) {
	t.Helper()
	res := host.Exec(t, []string{"peers", "key", "create"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("peers key create exited %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	inAddresses := false
	for _, line := range strings.Split(res.Stdout, "\n") {
		if line == "Addresses:" {
			inAddresses = true
			continue
		}
		if inAddresses {
			if strings.HasPrefix(line, "  ") {
				addresses = append(addresses, strings.TrimSpace(line))
				continue
			}
			inAddresses = false
		}
	}
	return addresses, rpConnectCommand(t, res.Stdout)
}
