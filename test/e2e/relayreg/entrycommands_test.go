//go:build e2e

package relayreg

import (
	"bytes"
	"fmt"
	"net"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// relayAddOutcomeBound covers peers config relay add's own wait for a relay it
// cannot verify: at most 10 s for the Broker to adopt the entry plus at most 60
// more seconds for its outcome, 70 s in all, plus 20 s for the node's process
// start and the ctl round trip. The harness's default exec bound of 30 s is
// shorter than the command's own bound, so this step names its own.
const relayAddOutcomeBound = 90 * time.Second

// runRelayShell runs script in node with the caller's KEY variable, if any.
func runRelayShell(t *testing.T, n *harness.Node, key, script string) harness.ExecResult {
	t.Helper()
	return runRelayShellWithin(t, n, key, script, 0)
}

// runRelayShellWithin is runRelayShell with an upper bound on the command; zero
// uses the harness default.
func runRelayShellWithin(t *testing.T, n *harness.Node, key, script string, timeout time.Duration) harness.ExecResult {
	t.Helper()
	env := map[string]string{"PATH": "/usr/local/bin:/usr/bin:/bin"}
	if key != "" {
		env["KEY"] = key
	}
	argv := []string{"sh", "-c", script}
	if timeout > 0 {
		return n.ExecTimeout(t, argv, env, timeout)
	}
	return n.Exec(t, argv, env)
}

// listBrokerRelays maps each relay list_brokers reports to its address, state
// and detail.
func listBrokerRelays(t *testing.T, sess *harness.Session) map[string]string {
	t.Helper()
	r := sess.Call(t, "list_brokers", map[string]any{})
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding list_brokers: %v", err)
	}
	relays := make(map[string]string, len(out.Relays))
	for _, relay := range out.Relays {
		relays[relay.Name] = relay.Address + "|" + relay.State + "|" + relay.Detail
	}
	return relays
}

// relayCmdStatus maps each configured relay to its state and detail.
func relayCmdStatus(t *testing.T, n *harness.Node) map[string]string {
	t.Helper()
	resp, detail := n.Oracle().Status(t)
	if detail != nil {
		t.Fatalf("status: %s", detail.GetMessage())
	}
	out := make(map[string]string)
	for _, info := range resp.GetRelays() {
		out[info.GetName()] = localpb.RelayStateName(info.GetState()) + "|" + info.GetDetail()
	}
	return out
}

// pipeRelayKey runs a peers command whose key comes from standard input.
func pipeRelayKey(t *testing.T, n *harness.Node, key string, args ...string) harness.ExecResult {
	t.Helper()
	return pipeRelayKeyWithin(t, n, key, 0, args...)
}

// pipeRelayKeyWithin is pipeRelayKey with an upper bound on the command; zero
// uses the harness default.
func pipeRelayKeyWithin(t *testing.T, n *harness.Node, key string, timeout time.Duration, args ...string) harness.ExecResult {
	t.Helper()
	quoted := make([]string, len(args))
	for i, arg := range args {
		quoted[i] = relayShellQuote(arg)
	}
	return runRelayShellWithin(t, n, key, "printf '%s\\n' \"$KEY\" | peers "+strings.Join(quoted, " "), timeout)
}

func relayShellQuote(arg string) string {
	return "'" + strings.ReplaceAll(arg, "'", `'\''`) + "'"
}

// writeRelayKeyFile writes key to path in node with mode.
func writeRelayKeyFile(t *testing.T, n *harness.Node, key, path string, mode string) {
	t.Helper()
	script := fmt.Sprintf("umask 022; printf '%%s\\n' \"$KEY\" > %s && chmod %s %s",
		relayShellQuote(path), mode, relayShellQuote(path))
	if res := runRelayShell(t, n, key, script); res.ExitCode != 0 {
		t.Fatalf("writing the key file: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
}

// requireNoRelayKey fails when text carries one of the keys.
func requireNoRelayKey(t *testing.T, what, text string, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if strings.Contains(text, key) {
			t.Fatalf("%s contains a relay API key", what)
		}
	}
}

// TestREQBrokerConfig133_RelayEntryNotChangeableByTools checks that neither
// set_config nor peers config set adds, changes or removes a relay entry, that
// each refusal names the right command and the configuration file, that the
// file and the Broker's relays stay as they were, and that get_config reports
// the entry.
func TestREQBrokerConfig133_RelayEntryNotChangeableByTools(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
	})
	hostA := rc.broker(t, "hostA")
	waitRelayState(t, hostA, "home", "registered", "")
	configPath := hostA.AccountHome() + "/.peers/config.yaml"
	op := rc.peer(t, "hostA", "cfg133op")

	relaysBefore := listBrokerRelays(t, op.sess)
	if got := relaysBefore["home"]; !strings.Contains(got, "|registered|") {
		t.Fatalf("relay home = %q before the refusals, want registered", got)
	}

	missingAddr := net.JoinHostPort(rc.c.Addr("relay1", "net"), "17555")
	unissued := unissuedKey
	cases := []struct {
		name  string
		key   string
		val   string
		hints []string
	}{
		{"address", "relays.home.address", missingAddr, []string{"peers config relay change home", "peers config relay remove home"}},
		{"trust control", "relays.home.trust_self_signed", "true", []string{"peers config relay change home", "peers config relay remove home"}},
		{"registration", "relays.home.register", "false", []string{"peers config relay change home", "peers config relay remove home"}},
		{"api key", "relays.home.api_key", unissued, []string{"peers config relay change home", "peers config relay remove home"}},
		{"remove an entry", "relays.home", "", []string{"peers config relay change home", "peers config relay remove home"}},
		{"add an entry", "relays.s.address", missingAddr, []string{"peers config relay add s"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := hostA.ReadConfig(t)
			r := op.sess.Call(t, "set_config", map[string]any{"key": tc.key, "value": tc.val})
			if !r.IsError {
				t.Fatalf("set_config %s = %q succeeded", tc.key, tc.val)
			}
			for _, want := range append([]string{"at a terminal", configPath}, tc.hints...) {
				if !strings.Contains(r.Text, want) {
					t.Errorf("the set_config refusal does not state %q: %s", want, r.Text)
				}
			}
			requireNoRelayKey(t, "the set_config refusal", r.Text, unissued)

			res := hostA.Exec(t, []string{"peers", "config", "set", tc.key, tc.val}, nil)
			if res.ExitCode == 0 {
				t.Fatalf("peers config set %s = %q succeeded", tc.key, tc.val)
			}
			for _, want := range append([]string{configPath}, tc.hints...) {
				if !strings.Contains(res.Stdout+res.Stderr, want) {
					t.Errorf("the peers config set refusal does not state %q: %s%s", want, res.Stdout, res.Stderr)
				}
			}
			requireNoRelayKey(t, "the peers config set refusal", res.Stdout+res.Stderr, unissued)
			if after := hostA.ReadConfig(t); !bytes.Equal(before, after) {
				t.Errorf("a refused %s rewrote the configuration file", tc.name)
			}
		})
	}

	if after := listBrokerRelays(t, op.sess); !reflect.DeepEqual(after, relaysBefore) {
		t.Errorf("the relays list_brokers reports changed: before %v, after %v", relaysBefore, after)
	}
	for _, item := range []string{"relays.home.address", "relays.home.trust_self_signed", "relays.home.register"} {
		if got, ok := configEntry(t, op.sess, item); !ok {
			t.Errorf("get_config has no %s", item)
		} else if strings.Contains(got, "not set") {
			t.Errorf("get_config %s = %q", item, got)
		}
	}
	if got, ok := configEntry(t, op.sess, "relays.home.api_key"); !ok || got != "(set)" {
		t.Errorf("get_config relays.home.api_key = %q (present %v), want (set)", got, ok)
	}
	if _, ok := configEntry(t, op.sess, "relays.s.address"); ok {
		t.Error("get_config listed the refused entry s")
	}
}

// TestREQBrokerConfig134_RelayEntryCommands checks peers config relay add,
// change, remove and list against a registrable relay, the key-file rules, a
// self-signed relay and the no-Broker path.
func TestREQBrokerConfig134_RelayEntryCommands(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  2,
		Users:   map[string][]string{"relay1": {"alice"}, "relay2": {"alice"}},
	})
	hostA := rc.broker(t, "hostA")
	rn := rc.relay(t, "relay1")
	rn2 := rc.relay(t, "relay2")
	addr := rn.Address()
	key := rc.key(t, "relay1", "alice")
	configPath := hostA.AccountHome() + "/.peers/config.yaml"

	// Add without a terminal: the key comes from a pipe.
	res := pipeRelayKey(t, hostA, key, "config", "relay", "add", "home", "--address", addr, "--key-file", "-")
	if res.ExitCode != 0 {
		t.Fatalf("config relay add home: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{
		fmt.Sprintf("Added relay entry home (%s) to the user-level Broker's configuration file %s.", addr, configPath),
		"The Broker adopted it; relay home is registered.",
	} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("config relay add home printed %q, want it to contain %q", res.Stdout, want)
		}
	}
	requireNoRelayKey(t, "config relay add home", res.Stdout+res.Stderr, key)
	waitRelayState(t, hostA, "home", "registered", "")

	res = hostA.Exec(t, []string{"peers", "config", "relay", "list"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("config relay list: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{"NAME", "ADDRESS", "REGISTER", "TRUST-SELF-SIGNED", "API-KEY", "STATE", "DETAIL", "home", addr, "registered", "set"} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("config relay list does not show %q:\n%s", want, res.Stdout)
		}
	}
	requireNoRelayKey(t, "config relay list", res.Stdout+res.Stderr, key)

	// A key file other accounts can read is refused and writes nothing; the
	// Broker's relays stay as they were.
	relaysBeforeKeyFile := relayCmdStatus(t, hostA)
	before := hostA.ReadConfig(t)
	writeRelayKeyFile(t, hostA, key, "/tmp/relay-key-644", "0644")
	res = hostA.Exec(t, []string{"peers", "config", "relay", "add", "office", "--address", net.JoinHostPort(rc.c.Addr("relay1", "net"), "17551"), "--key-file", "/tmp/relay-key-644"}, nil)
	if res.ExitCode == 0 {
		t.Fatal("config relay add accepted a world-readable key file")
	}
	for _, want := range []string{"/tmp/relay-key-644 can be read or written by other accounts; restrict it with chmod 600 /tmp/relay-key-644", "run the command again"} {
		if !strings.Contains(res.Stdout+res.Stderr, want) {
			t.Errorf("the key-file refusal does not state %q: %s%s", want, res.Stdout, res.Stderr)
		}
	}
	if after := hostA.ReadConfig(t); !bytes.Equal(before, after) {
		t.Error("the refused key file rewrote the configuration file")
	}
	if after := relayCmdStatus(t, hostA); !reflect.DeepEqual(after, relaysBeforeKeyFile) {
		t.Errorf("the refused key file changed the Broker's relays: before %v, after %v", relaysBeforeKeyFile, after)
	}

	// A mode-0600 key file replaces the key and the Broker registers with it.
	// The relay logs a registration when the connection closes, so the old
	// key's registration closing and the Broker staying registered after the
	// old key is revoked prove the new key is the one in use.
	oldID := rc.keyID(t, "relay1", "alice")
	newKey, _ := rn.IssueKey(t, "alice")
	writeRelayKeyFile(t, hostA, newKey, "/tmp/relay-key-600", "0600")
	res = hostA.Exec(t, []string{"peers", "config", "relay", "change", "home", "--key-file", "/tmp/relay-key-600"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("config relay change --key-file: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "The Broker adopted it; relay home is registered.") {
		t.Errorf("config relay change printed %q, want the registered line", res.Stdout)
	}
	requireNoRelayKey(t, "config relay change", res.Stdout+res.Stderr, key, newKey)
	harness.Eventually(t, harness.EventTimeout, "the registration under the old key to close", func() (bool, string) {
		records, _ := rn.ConnLog(t)
		for _, record := range records {
			if record.Kind == "registration" && record.KeyID == oldID {
				return true, ""
			}
		}
		return false, "the old key's registration is still open"
	})
	if revoke := rn.Command(t, "key", "revoke", oldID); revoke.ExitCode != 0 {
		t.Fatalf("peers relay key revoke: exit %d: %s%s", revoke.ExitCode, revoke.Stdout, revoke.Stderr)
	}
	harness.Consistently(t, 2*time.Second, "the Broker to stay registered without the revoked key", func() (bool, string) {
		state := relayCmdStatus(t, hostA)["home"]
		return strings.HasPrefix(state, "registered|"), fmt.Sprintf("relay home = %q", state)
	})

	// An entry added with registration off stays off. It must name a relay that
	// accepts its key, and one address holds one entry, so it points at relay2
	// and uses a key issued there.
	offKey, _ := rn2.IssueKey(t, "alice")
	offAddr := rn2.Address()
	res = pipeRelayKey(t, hostA, offKey, "config", "relay", "add", "off", "--address", offAddr, "--key-file", "-", "--register=false")
	if res.ExitCode != 0 {
		t.Fatalf("config relay add --register=false: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "The Broker adopted it; relay off is registration off and the relay accepted its key.") {
		t.Errorf("config relay add --register=false printed %q, want the registration-off line", res.Stdout)
	}

	// A self-signed relay is refused until the trust control is set, then
	// accepts the entry through peers config relay change.
	hosts := []string{rc.c.Addr("relay2", "net"), "relay2"}
	leaf, err := node.SelfSignedLeaf(node.LeafOptions{Hosts: hosts})
	if err != nil {
		t.Fatalf("creating the self-signed leaf: %v", err)
	}
	const selfSignedPort = "17445"
	selfSignedAddr := net.JoinHostPort(rc.c.Addr("relay2", "net"), selfSignedPort)
	// The entry names the node's address, so the relay must state that address
	// as its canonical one (REQ-relay-080).
	rc.c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen:  ":" + selfSignedPort,
		Address: selfSignedAddr,
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
	selfKey, _ := rn.IssueKey(t, "alice")
	res = pipeRelayKeyWithin(t, hostA, selfKey, relayAddOutcomeBound, "config", "relay", "add", "signed", "--address", selfSignedAddr, "--key-file", "-")
	if res.ExitCode != 1 {
		t.Fatalf("config relay add against a self-signed relay: exit %d, want 1: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{"The Broker adopted it; relay signed is registering: ", "peers config relay change signed --trust-self-signed"} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("config relay add against a self-signed relay printed %q, want it to contain %q", res.Stdout, want)
		}
	}
	res = hostA.Exec(t, []string{"peers", "config", "relay", "change", "signed", "--trust-self-signed"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("config relay change --trust-self-signed: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "The Broker adopted it; relay signed is registered.") {
		t.Errorf("config relay change --trust-self-signed printed %q, want the registered line", res.Stdout)
	}

	// Remove drops the entry, the relay registration and the Relays table row.
	res = hostA.Exec(t, []string{"peers", "config", "relay", "remove", "home"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("config relay remove home: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{
		fmt.Sprintf("Removed relay entry home (%s) from the user-level Broker's configuration file %s.", addr, configPath),
		"The Broker adopted it.",
	} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("config relay remove printed %q, want it to contain %q", res.Stdout, want)
		}
	}
	harness.Eventually(t, harness.EventTimeout, "the relay to drop the removed registration", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations == 0, fmt.Sprintf("registrations = %d", status.Registrations)
	})
	resp, detail := hostA.Oracle().Status(t)
	if detail != nil {
		t.Fatalf("status: %s", detail.GetMessage())
	}
	for _, info := range resp.GetRelays() {
		if info.GetName() == "home" {
			t.Fatalf("the Relays table still holds home: %+v", info)
		}
	}

	// A key typed at the prompt: the entry is added and the Broker registers,
	// while neither the command's output nor the terminal shows the key.
	rn.AddUser(t, "promptuser")
	promptKey, _ := rn.IssueKey(t, "promptuser")
	prompt := hostA.TerminalRun(t, harness.TerminalRunSpec{
		Args:   []string{"config", "relay", "add", "prompt", "--address", addr, "--key-file", "-"},
		Prompt: "Relay API key: ",
		Lines:  []string{promptKey},
	})
	if prompt.ExitCode != 0 {
		t.Fatalf("config relay add at the prompt exited %d: %s%s", prompt.ExitCode, prompt.Output, prompt.Stderr)
	}
	if !strings.Contains(prompt.Output, "The Broker adopted it; relay prompt is registered.") {
		t.Errorf("config relay add at the prompt printed %q, want the adoption and registration line", prompt.Output)
	}
	for _, text := range []string{prompt.Output, prompt.Stderr} {
		if strings.Contains(text, promptKey) {
			t.Fatalf("the terminal or the command's error output shows the key")
		}
	}
	waitRelayState(t, hostA, "prompt", "registered", "")

	// With no Broker running, add writes the file and says the change applies
	// at the next start. The node's account is not root, so the no-Broker rule
	// picks its own user-level file.
	hostA.StopBroker(t, syscall.SIGTERM)
	noBrokerKey, _ := rn.IssueKey(t, "alice")
	noBrokerAddr := net.JoinHostPort(rc.c.Addr("relay1", "net"), "17553")
	res = pipeRelayKey(t, hostA, noBrokerKey, "config", "relay", "add", "later", "--address", noBrokerAddr, "--key-file", "-")
	if res.ExitCode != 0 {
		t.Fatalf("config relay add with no Broker: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range []string{
		"No Broker is running; the change applies when the Broker starts.",
		fmt.Sprintf("to the user-level Broker's configuration file %s.", configPath),
	} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("config relay add with no Broker printed %q, want it to contain %q", res.Stdout, want)
		}
	}
	if got := string(hostA.ReadConfig(t)); !strings.Contains(got, "later:") {
		t.Errorf("the no-Broker add did not write the entry:\n%s", got)
	}
	requireNoRelayKey(t, "config relay add with no Broker", res.Stdout+res.Stderr, noBrokerKey)
}
