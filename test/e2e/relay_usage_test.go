//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// rusRelayedConnectionsLimit is the relay user alice's limit on relayed
	// connections, set in the relay's configuration.
	rusRelayedConnectionsLimit = 32

	// rusMessageBytes is how many bytes the sender sends over the relayed link.
	// It is well above the handshake's background traffic, so the reported
	// bytes sent are the message's.
	rusMessageBytes = 64 * 1024

	// rusProbeInterval is the relay probe interval the test build uses in place
	// of the product's five minutes.
	rusProbeInterval = 5 * time.Second

	// rusUsageRefreshBound is how long the Relays table may take to show the
	// relay user's usage. It stands in for REQ-broker-config-136's five minutes
	// through the test hook: one shortened probe interval plus one event timeout.
	rusUsageRefreshBound = rusProbeInterval + harness.EventTimeout
)

// rusStartBroker starts a Broker with env added to its environment and the
// given relays.yaml written before it starts.
func rusStartBroker(t *testing.T, host *harness.Node, config string, env map[string]string, relays ...string) {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: strings.Join(relays, ""), Env: env})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

// TestRelayUsageInStatus checks REQ-broker-config-136: a Broker's relay entry
// holds a key of relay user alice, whose limit is 32 relayed connections, and
// the Broker holds one relayed link through that relay over which it sent N
// bytes. Within five minutes of the transfer the Relays table of peers-broker
// status shows alice, 1/32 relayed connections and at least N bytes sent, while
// the relays item of list_brokers keeps its four fields and gains no usage
// fields.
func TestRelayUsageInStatus(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}

	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{
		ConfigYAML: fmt.Sprintf("user_limits:\n  alice:\n    relayed_connections: %d\n", rusRelayedConnectionsLimit),
	})
	relay.AddUser(t, "alice")
	key, _ := relay.IssueKey(t, "alice")
	relay.AddUser(t, "bob")
	keyB, _ := relay.IssueKey(t, "bob")
	rsWaitKeys(t, relay, 2)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	// A holds alice's key and registers; B, the dialer, holds bob's key, so the
	// one relayed connection is counted for both relay users separately.
	rusStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers),
		map[string]string{"PEERS_TEST_RELAY_CLIENT_PROBE_INTERVAL": rusProbeInterval.String()},
		harness.RelayEntriesYAML(harness.RelayEntry{Name: "r", Address: relay.Address(), APIKey: key, Register: true}))
	rpfStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay.Address(), APIKey: keyB, Register: false}))
	rsWaitRegistered(t, relay, 1)
	// No direct path: the link, and so the message, must go through the relay.
	c.BlockPair(t, "hostA", "hostB")

	sender := rjAgent(t, hostA, "sender")
	defer sender.End(t)
	receiver := rjAgent(t, hostB, "receiver")
	defer receiver.End(t)
	// Agents see each other only within a shared topic, so both join one before
	// the message flows over the relayed link.
	pairJoin(t, sender, "relay-usage")
	pairJoin(t, receiver, "relay-usage")

	keyOut := rpfCreateKey(t, sender)
	address := rpfAddressAt(t, keyOut, relay.Address())
	r := receiver.Call(t, "connect_broker", map[string]any{"address": address, "key": keyOut.Key})
	r.MustOK(t)
	rweWaitConnected(t, hostA, "hostB.peer")
	rweWaitConnected(t, hostB, "hostA.peer")

	// Send N bytes over the one relayed link and wait until they arrive, so the
	// relay has forwarded the traffic the Relays table must report.
	body := strings.Repeat("x", rusMessageBytes)
	r = sender.Call(t, "send_message", map[string]any{"to": "receiver@hostB.peer", "message": body})
	r.MustOK(t)
	if frame := receiver.WaitFrame(t, harness.EventTimeout); !strings.Contains(frame.Content, body) {
		t.Fatalf("the receiver got %q, want the %d-byte message", frame.Content, rusMessageBytes)
	}

	rusWaitRelayUsage(t, hostA, "r", "alice", fmt.Sprintf("1/%d", rusRelayedConnectionsLimit), rusMessageBytes)
	rusAssertRelayFields(t, sender)
}

// rusWaitRelayUsage waits until the Relays table of peers-broker status shows
// the named relay with the USER cell naming user, the CONNECTIONS cell showing
// conns and the SENT cell showing at least bytesAtLeast bytes.
func rusWaitRelayUsage(t *testing.T, host *harness.Node, name, user, conns string, bytesAtLeast int64) {
	t.Helper()
	harness.Eventually(t, rusUsageRefreshBound, "the Relays table shows the relay user's usage", func() (bool, string) {
		header, rows, err := rusRelayRows(t, host)
		if err != nil {
			return false, err.Error()
		}
		userCol := rsColumn(header, "USER")
		connsCol := rsColumn(header, "CONNECTIONS")
		sentCol := rsColumn(header, "SENT")
		if userCol < 0 || connsCol < 0 || sentCol < 0 {
			return false, fmt.Sprintf("the Relays table header lacks USER, CONNECTIONS or SENT: %v", header)
		}
		row, ok := rows[name]
		if !ok {
			return false, "the relay row is missing"
		}
		widest := max(userCol, max(connsCol, sentCol))
		if len(row) <= widest {
			return false, fmt.Sprintf("the relay row has %d cells, want at least %d: %v", len(row), widest+1, row)
		}
		if got := strings.TrimSpace(row[userCol]); got != user {
			return false, fmt.Sprintf("the USER cell is %q, want %q", got, user)
		}
		if got := strings.TrimSpace(row[connsCol]); got != conns {
			return false, fmt.Sprintf("the CONNECTIONS cell is %q, want %q", got, conns)
		}
		if !rusCellBytesAtLeast(row[sentCol], bytesAtLeast) {
			return false, fmt.Sprintf("the SENT cell %q is below %d bytes", row[sentCol], bytesAtLeast)
		}
		return true, ""
	})
}

// rusRelayRows runs peers-broker status and returns the Relays table header and
// one cell slice per row, keyed by the row's name.
func rusRelayRows(t *testing.T, host *harness.Node) ([]string, map[string][]string, error) {
	t.Helper()
	res := host.ExecProgram(t, []string{"/usr/local/bin/peers", "status"}, progname.Broker, nil)
	if res.ExitCode != 0 {
		return nil, nil, fmt.Errorf("peers-broker status exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	lines := strings.Split(res.Stdout, "\n")
	for i := 0; i < len(lines); i++ {
		if !strings.HasPrefix(strings.TrimSpace(lines[i]), "Relays (") {
			continue
		}
		if i+1 >= len(lines) {
			return nil, nil, fmt.Errorf("the Relays heading has no table")
		}
		header := rsCellSeparator.Split(strings.TrimSpace(lines[i+1]), -1)
		if len(header) == 0 || rsColumn(header, "NAME") < 0 {
			return nil, nil, fmt.Errorf("the Relays table header has no NAME: %v", header)
		}
		rows := map[string][]string{}
		for _, line := range lines[i+2:] {
			if strings.TrimSpace(line) == "" {
				break
			}
			cells := rsCellSeparator.Split(strings.TrimSpace(line), -1)
			rows[cells[0]] = cells
		}
		return header, rows, nil
	}
	return nil, nil, fmt.Errorf("the output has no Relays table")
}

// rusCellBytesAtLeast parses cell as a byte count and reports whether it is at
// least want. The number may be followed by a unit with or without a space, and
// thousands separators are allowed.
func rusCellBytesAtLeast(cell string, want int64) bool {
	s := strings.ReplaceAll(strings.TrimSpace(cell), ",", "")
	s = strings.ReplaceAll(s, " ", "")
	split := 0
	for split < len(s) {
		c := s[split]
		if (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '+' {
			split++
			continue
		}
		break
	}
	if split == 0 {
		return false
	}
	value, err := strconv.ParseFloat(s[:split], 64)
	if err != nil {
		return false
	}
	multiplier := 1.0
	switch strings.ToLower(s[split:]) {
	case "", "b", "byte", "bytes":
	case "kb":
		multiplier = 1000
	case "kib":
		multiplier = 1024
	case "mb":
		multiplier = 1000 * 1000
	case "mib":
		multiplier = 1024 * 1024
	case "gb":
		multiplier = 1000 * 1000 * 1000
	case "gib":
		multiplier = 1024 * 1024 * 1024
	default:
		return false
	}
	return value*multiplier >= float64(want)
}

// rusAssertRelayFields checks that each relays item of list_brokers holds
// exactly its name, address, state and detail fields and none of the usage
// fields the Relays table carries (REQ-broker-config-136).
func rusAssertRelayFields(t *testing.T, session *harness.Session) {
	t.Helper()
	r := session.Call(t, "list_brokers", nil)
	r.MustOK(t)
	var out struct {
		Relays []map[string]json.RawMessage `json:"relays"`
	}
	if err := json.Unmarshal(r.Structured, &out); err != nil {
		t.Fatalf("decoding list_brokers: %v", err)
	}
	if len(out.Relays) == 0 {
		t.Fatalf("list_brokers listed no relays")
	}
	allowed := map[string]bool{"name": true, "address": true, "state": true, "detail": true}
	for _, relay := range out.Relays {
		for field := range relay {
			if !allowed[field] {
				t.Fatalf("a relays item gained the field %q; list_brokers keeps name, address, state and detail", field)
			}
		}
		for field := range allowed {
			if _, ok := relay[field]; !ok {
				t.Fatalf("a relays item is missing the field %q", field)
			}
		}
	}
}
