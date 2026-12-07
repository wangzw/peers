//go:build e2e

package relayreg

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
	"google.golang.org/protobuf/encoding/protojson"
)

// TestREQBrokerConfig073_RegisterUnlessOff checks that a relay entry without a
// registration setting registers by default, and that setting registration off
// drops the registration.
func TestREQBrokerConfig073_RegisterUnlessOff(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
	})
	rn := rc.relay(t, "relay1")
	hostA := rc.broker(t, "hostA")
	key := rc.key(t, "relay1", "alice")

	// The entry omits register, so the default keeps the registration.
	setRelayEntryYAML(t, hostA, fmt.Sprintf("relays:\n  home:\n    address: %q\n    api_key: %q\n", rn.Address(), key))
	waitRelayState(t, hostA, "home", "registered", "")
	harness.Eventually(t, harness.EventTimeout, "the relay to count the registration", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations == 1, fmt.Sprintf("registrations = %d", status.Registrations)
	})

	setRelayEntry(t, hostA, rn.Entry("home", key, false))
	waitRelayState(t, hostA, "home", "registration off", "")
	harness.Eventually(t, harness.EventTimeout, "the relay to drop the registration", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations == 0, fmt.Sprintf("registrations = %d", status.Registrations)
	})
}

// TestREQBrokerConfig075_KeyNotSetThroughTools checks that a relay API key
// authenticates the Broker and that neither a tool nor peers config set can
// set, change or empty it.
func TestREQBrokerConfig075_KeyNotSetThroughTools(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
	})
	rn := rc.relay(t, "relay1")
	hostA := rc.broker(t, "hostA")
	key := rc.key(t, "relay1", "alice")
	waitRelayState(t, hostA, "home", "registered", "")

	op := rc.peer(t, "hostA", "cfg75op")
	before := hostA.ReadConfig(t)
	configPath := hostA.AccountHome() + "/.peers/config.yaml"

	for _, value := range []string{"prk_relayreg_075_other", ""} {
		r := op.sess.Call(t, "set_config", map[string]any{"key": "relays.home.api_key", "value": value})
		if !r.IsError {
			t.Fatalf("set_config relays.home.api_key = %q succeeded", value)
		}
		for _, want := range []string{"peers config relay change home", "peers config relay remove home", configPath} {
			if !strings.Contains(r.Text, want) {
				t.Errorf("set_config refusal for %q does not state %q: %s", value, want, r.Text)
			}
		}
	}

	for _, value := range []string{"prk_relayreg_075_terminal", ""} {
		res := hostA.Exec(t, []string{"peers", "config", "set", "relays.home.api_key", value}, nil)
		if res.ExitCode == 0 {
			t.Fatalf("peers config set relays.home.api_key = %q succeeded", value)
		}
		for _, want := range []string{"peers config relay change home", configPath} {
			if out := res.Stdout + res.Stderr; !strings.Contains(out, want) {
				t.Errorf("the terminal refusal for %q does not state %q: %s", value, want, out)
			}
		}
	}

	if after := hostA.ReadConfig(t); !bytes.Equal(before, after) {
		t.Errorf("a refused key change rewrote the configuration file:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	// The key the Broker authenticates with is still alice's, so it stays
	// registered and the relay keeps one registration.
	waitRelayState(t, hostA, "home", "registered", "")
	harness.Eventually(t, harness.EventTimeout, "the relay to still count the registration", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations == 1, fmt.Sprintf("registrations = %d", status.Registrations)
	})
	if !strings.Contains(string(hostA.ReadConfig(t)), key) {
		t.Errorf("the configuration file no longer holds the key the Broker registered with")
	}
}

// TestREQBrokerConfig076_NoKeyInOutput checks that neither relay API key value
// reaches a tool result, terminal output, the runtime log or the audit log
// while the Broker registers first with one key and then with its replacement.
func TestREQBrokerConfig076_NoKeyInOutput(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  2,
		Users:   map[string][]string{"relay1": {"alice"}, "relay2": {"alice"}},
	})
	rn := rc.relay(t, "relay1")
	rn2 := rc.relay(t, "relay2")
	hostA := rc.broker(t, "hostA")
	first := rc.key(t, "relay1", "alice")
	second, _ := rn.IssueKey(t, "alice")
	firstID := rc.keyID(t, "relay1", "alice")

	setRelayEntry(t, hostA, rn.Entry("home", first, true))
	waitRelayState(t, hostA, "home", "registered", "")
	op := rc.peer(t, "hostA", "cfg76op")

	var collected bytes.Buffer
	collectConfigOutputs(t, op.sess, hostA, &collected)

	// Replacing the key in the file makes the Broker register with the new one;
	// the old registration's connection log line names the first key.
	setRelayEntry(t, hostA, rn.Entry("home", second, true))
	harness.Eventually(t, harness.EventTimeout, "the registration under the first key to close", func() (bool, string) {
		records, _ := rn.ConnLog(t)
		for _, record := range records {
			if record.Kind == "registration" && record.KeyID == firstID {
				return true, ""
			}
		}
		return false, "the first key's registration is still open"
	})
	waitRelayState(t, hostA, "home", "registered", "")
	// Revoking the old key proves the Broker no longer authenticates with it.
	if revoke := rn.Command(t, "key", "revoke", firstID); revoke.ExitCode != 0 {
		t.Fatalf("peers relay key revoke: exit code %d: %s%s", revoke.ExitCode, revoke.Stdout, revoke.Stderr)
	}
	harness.Consistently(t, 2*time.Second, "the Broker to stay registered without the revoked first key", func() (bool, string) {
		resp, detail := hostA.Oracle().Status(t)
		if detail != nil {
			return false, fmt.Sprintf("status failed: %s", detail.GetMessage())
		}
		for _, info := range resp.GetRelays() {
			if info.GetName() == "home" {
				return info.GetState() == localpb.RelayState_RELAY_STATE_REGISTERED,
					fmt.Sprintf("state is %v (%s)", info.GetState(), info.GetDetail())
			}
		}
		return false, "the relay entry is missing"
	})
	collectConfigOutputs(t, op.sess, hostA, &collected)

	// Adding an entry reads its key from a pipe and changing it reads the new
	// key from a file; neither value may reach an output. The second entry must
	// name a relay that accepts its key, and one address holds one entry, so it
	// points at relay2 and uses keys issued there.
	third, _ := rn2.IssueKey(t, "alice")
	extraAddr := rn2.Address()
	res := pipeRelayKey(t, hostA, third, "config", "relay", "add", "office", "--address", extraAddr, "--key-file", "-", "--register=false")
	if res.ExitCode != 0 {
		t.Fatalf("peers config relay add: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	collected.WriteString(res.Stdout)
	collected.WriteString(res.Stderr)

	fourth, _ := rn2.IssueKey(t, "alice")
	writeRelayKeyFile(t, hostA, fourth, "/tmp/relay-key-600", "0600")
	res = hostA.Exec(t, []string{"peers", "config", "relay", "change", "office", "--key-file", "/tmp/relay-key-600"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("peers config relay change: exit %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	collected.WriteString(res.Stdout)
	collected.WriteString(res.Stderr)
	collectConfigOutputs(t, op.sess, hostA, &collected)
	if list := hostA.Exec(t, []string{"peers", "config", "relay", "list"}, nil); list.ExitCode == 0 {
		collected.WriteString(list.Stdout)
		collected.WriteString(list.Stderr)
	}

	if log := hostA.BrokerLog(t); len(log) == 0 {
		t.Fatalf("the Broker's runtime log is empty; an absent key would not be evidence")
	} else {
		collected.Write(log)
	}
	events, detail := hostA.Oracle().Audit(t, time.Time{}, 0)
	if detail != nil {
		t.Fatalf("reading the audit log: %s", detail.GetMessage())
	}
	if len(events) == 0 {
		t.Fatalf("the Broker's audit log is empty; an absent key would not be evidence")
	}
	for _, event := range events {
		data, err := protojson.Marshal(event)
		if err != nil {
			t.Fatalf("encoding an audit event: %v", err)
		}
		collected.Write(data)
	}

	for _, secret := range []string{first, second, third, fourth} {
		if bytes.Contains(collected.Bytes(), []byte(secret)) {
			t.Fatalf("a collected output contains the relay API key %q", secret)
		}
	}
}

// TestREQBrokerConfig079_RelayItemsLimit checks that more than four relay
// entries set to register are refused at startup and during operation, while
// four start and the refused changes keep the original value.
func TestREQBrokerConfig079_RelayItemsLimit(t *testing.T) {
	c := harness.Up(t, harness.TopoRelay(2, 2))
	hostA := c.Node("hostA")
	key := unissuedKey

	entries := []harness.RelayEntry{
		{Name: "r1", Address: relayAddrOn(c, "relay1", "17444"), APIKey: key, Register: true},
		{Name: "r2", Address: relayAddrOn(c, "relay2", "17444"), APIKey: key, Register: true},
		{Name: "r3", Address: relayAddrOn(c, "relay1", "17503"), APIKey: key, Register: true},
		{Name: "r4", Address: relayAddrOn(c, "relay2", "17504"), APIKey: key, Register: true},
	}

	five := append(append([]harness.RelayEntry(nil), entries...),
		harness.RelayEntry{Name: "r5", Address: relayAddrOn(c, "relay1", "17505"), APIKey: key, Register: true})
	start := hostA.StartBroker(t, harness.BrokerSpec{ConfigYAML: harness.RelayEntriesYAML(five...)})
	if start.Running {
		t.Fatalf("the Broker started with five relay entries set to register")
	}
	for _, want := range []string{"relay", "register", "at most"} {
		if !strings.Contains(start.StderrLast, want) {
			t.Errorf("the startup failure %q does not contain %q", start.StderrLast, want)
		}
	}

	four := append(append([]harness.RelayEntry(nil), entries...),
		harness.RelayEntry{Name: "r5", Address: relayAddrOn(c, "relay1", "17505"), APIKey: key, Register: false})
	mustStartBroker(t, hostA, harness.RelayEntriesYAML(four...))
	if got := relayItemCount(t, hostA); got != 4 {
		t.Fatalf("the advertised address list holds %d relay items, want 4", got)
	}

	sess := hostA.StartSession(t, harness.SessionSpec{Name: "cfg79op", StartMCP: true})
	harness.WaitConnected(t, sess, harness.EventTimeout)

	// Adding a sixth entry set to register is refused; the run keeps the four
	// items and the configuration the Broker serves.
	valid := hostA.ReadConfig(t)
	hostA.WriteConfig(t, harness.ConfigYAML(string(valid), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r6", Address: relayAddrOn(c, "relay1", "17506"), APIKey: key, Register: true})))
	harness.Consistently(t, 2*time.Second, "the advertised list to stay at four relay items", func() (bool, string) {
		return relayItemCount(t, hostA) == 4, fmt.Sprintf("relay items = %d", relayItemCount(t, hostA))
	})
	if entry, ok := configEntry(t, sess, "relays.r6.address"); ok {
		t.Fatalf("the Broker adopted the sixth relay entry: %s", entry)
	}

	// Put back the valid file of four entries set to register and a fifth not
	// registering, so the terminal change below starts from those four and its
	// edit is what would leave five registering.
	hostA.WriteConfig(t, string(valid))

	// Turning registration on for the fifth entry is refused, both through a
	// tool, which may not change a relay entry at all, and through the terminal
	// command, whose edit would leave five entries set to register.
	configPath := hostA.AccountHome() + "/.peers/config.yaml"
	beforeChange := hostA.ReadConfig(t)
	r := sess.Call(t, "set_config", map[string]any{"key": "relays.r5.register", "value": "true"})
	if !r.IsError {
		t.Fatalf("set_config relays.r5.register = true succeeded")
	}
	for _, want := range []string{"peers config relay change r5", "peers config relay remove r5", configPath} {
		if !strings.Contains(r.Text, want) {
			t.Fatalf("the set_config refusal does not state %q: %s", want, r.Text)
		}
	}
	res := hostA.Exec(t, []string{"peers", "config", "relay", "change", "r5", "--register"}, nil)
	if res.ExitCode == 0 {
		t.Fatal("peers config relay change r5 --register succeeded")
	}
	for _, want := range []string{"relays", "at most 4"} {
		if !strings.Contains(res.Stdout+res.Stderr, want) {
			t.Fatalf("the relay change refusal does not state %q: %s%s", want, res.Stdout, res.Stderr)
		}
	}
	if after := hostA.ReadConfig(t); !bytes.Equal(beforeChange, after) {
		t.Fatalf("the refused relay change rewrote the configuration file")
	}
	if got, ok := configEntry(t, sess, "relays.r5.register"); !ok || got != "false" {
		t.Fatalf("relays.r5.register reads %q (present %v), want false", got, ok)
	}
	if got := relayItemCount(t, hostA); got != 4 {
		t.Fatalf("the advertised address list holds %d relay items after the refusals, want 4", got)
	}
}

// setRelayEntryYAML merges a raw relays fragment into the Broker's running
// configuration, leaving its other keys in place.
func setRelayEntryYAML(t *testing.T, broker *harness.Node, relaysYAML string) {
	t.Helper()
	broker.WriteConfig(t, harness.ConfigYAML(string(broker.ReadConfig(t)), relaysYAML))
}

// relayAddrOn returns a host:port on the named node's network address.
func relayAddrOn(c *harness.Cluster, node, port string) string {
	return c.Addr(node, "net") + ":" + port
}

// relayItemCount returns the number of relay items in the Broker's advertised
// address list.
func relayItemCount(t *testing.T, broker *harness.Node) int {
	t.Helper()
	resp, detail := broker.Oracle().Status(t)
	if detail != nil {
		t.Fatalf("status failed: %s", detail.GetMessage())
	}
	count := 0
	for _, item := range resp.GetAdvertisedAddresses() {
		if item.GetKind() == "relay" {
			count++
		}
	}
	return count
}

// collectConfigOutputs reads the configuration through the session's tools and
// through the terminal command, appending every result to collected.
func collectConfigOutputs(t *testing.T, sess *harness.Session, broker *harness.Node, collected *bytes.Buffer) {
	t.Helper()
	all := sess.Call(t, "get_config", map[string]any{})
	all.MustOK(t)
	collected.WriteString(all.Text)
	collected.Write(all.Structured)
	one := sess.Call(t, "get_config", map[string]any{"key": "relays.home.api_key"})
	one.MustOK(t)
	collected.WriteString(one.Text)
	collected.Write(one.Structured)
	list := broker.Exec(t, []string{"peers", "config", "list"}, nil)
	collected.WriteString(list.Stdout)
	collected.WriteString(list.Stderr)
}

// configEntry returns the value of one configuration key as a session reads it.
func configEntry(t *testing.T, sess *harness.Session, key string) (string, bool) {
	t.Helper()
	r := sess.Call(t, "get_config", map[string]any{"key": key})
	if r.IsError {
		return "", false
	}
	out, err := harness.Decode[mcpserver.GetConfigOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding get_config %s: %v", key, err)
	}
	for _, entry := range out.Entries {
		if entry.Key == key {
			return entry.Value, true
		}
	}
	return "", false
}
