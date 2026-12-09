//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

// rdrNoticePrefix and rdrNoticeSuffix bracket the notice line a relay's
// dial_refused leaves in the target's peers-broker status: the event's RFC
// 3339 time sits between them and the limit is named in the suffix
// (REQ-broker-config-137).
const (
	rdrNoticePrefix = "relay " + rplRelayName + ": a dial to this Broker was refused at "
	rdrNoticeSuffix = " because this relay user is at its relayed connections limit"
	// rdrCannotJoin is the refusal a dialer sees when the target's relay user
	// is at a limit: the relay names neither the target's user nor its limit.
	rdrCannotJoin = "relay cannot join the connection at this time"
)

// TestRelayDialRefusedNotice checks that, when a relay refuses a dial to a
// Broker because that Broker's relay user is at its relayed-connections limit,
// the target's peers-broker status shows below the Relays table one line
// naming the relay, the event's time and the limit, and that neither the dialer
// nor the paired Broker shows it (REQ-broker-config-137).
func TestRelayDialRefusedNotice(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(3, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB", "hostC"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{
		ConfigYAML: "user_limits:\n  alice:\n    relayed_connections: 1\n",
	})
	relay1.AddUser(t, "alice")
	keyA, _ := relay1.IssueKey(t, "alice")
	relay1.AddUser(t, "bob")
	keyB, _ := relay1.IssueKey(t, "bob")
	relay1.AddUser(t, "carol")
	keyC, _ := relay1.IssueKey(t, "carol")
	rplWaitKeys(t, relay1, 3)

	hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
	// Only A registers. alice is the target's relay user with one relayed
	// connection allowed, so the one relayed link B holds fills it; B and C
	// keep their default limits and never register.
	rplStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rplRelayName, Address: relay1.Address(), APIKey: keyA, Register: true},
	))
	rplStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rplRelayName, Address: relay1.Address(), APIKey: keyB, Register: false},
	))
	rplStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rplRelayName, Address: relay1.Address(), APIKey: keyC, Register: false},
	))
	rplWaitRegistered(t, relay1, 1)

	opA := rplOperator(t, hostA)
	defer opA.End(t)
	opB := rplOperator(t, hostB)
	defer opB.End(t)
	opC := rplOperator(t, hostC)
	defer opC.End(t)

	// Pair B with A through the relay and keep the link, so alice sits at its
	// one relayed connection.
	c.BlockPair(t, "hostA", "hostB")
	pairKey := rplCreateKey(t, opA)
	r := opB.Call(t, "connect_broker", map[string]any{"address": rplAddressAt(t, pairKey, relay1.Address()), "key": pairKey.Key})
	r.MustOK(t)
	rplWaitConnected(t, hostA, "hostB.peer")
	rplWaitConnected(t, hostB, "hostA.peer")

	// No refusal has happened, so A shows no line below the Relays table.
	if lines, err := rdrStatusPostRows(t, hostA); err != nil {
		t.Fatalf("reading A's status before the refusal: %v", err)
	} else if len(lines) != 0 {
		t.Fatalf("A's status shows lines below the Relays table before any refusal: %v", lines)
	}

	// C dials A through the relay; alice is at its limit, so the relay refuses
	// the dial and reports it on A's registration.
	dialKey := rplCreateKey(t, opA)
	dialAt := time.Now()
	rplCase(t, "the target's relay user", hostC, opC,
		rplAddressAt(t, dialKey, relay1.Address()), dialKey.Key, rdrCannotJoin)

	// Within a bounded wait, A's status shows exactly one line after the table
	// rows and before any ignored: or blank line.
	var noticeLine string
	harness.Eventually(t, harness.EventTimeout, "the dial-refused notice in A's status", func() (bool, string) {
		lines, err := rdrStatusPostRows(t, hostA)
		if err != nil {
			return false, err.Error()
		}
		if len(lines) == 0 {
			return false, "no line below the Relays table"
		}
		if len(lines) > 1 {
			return false, fmt.Sprintf("%d lines below the Relays table: %v", len(lines), lines)
		}
		line := lines[0]
		if !strings.HasPrefix(line, rdrNoticePrefix) || !strings.HasSuffix(line, rdrNoticeSuffix) {
			return false, fmt.Sprintf("the line below the Relays table is %q", line)
		}
		noticeLine = line
		return true, ""
	})
	readAt := time.Now()
	at, err := time.Parse(time.RFC3339, strings.TrimSuffix(strings.TrimPrefix(noticeLine, rdrNoticePrefix), rdrNoticeSuffix))
	if err != nil {
		t.Fatalf("the notice %q states no RFC 3339 time: %v", noticeLine, err)
	}
	if at.Before(dialAt.Truncate(time.Second)) {
		t.Fatalf("the notice time %s is before the dial at %s", at.Format(time.RFC3339), dialAt.Format(time.RFC3339))
	}
	if at.After(readAt) {
		t.Fatalf("the notice time %s is after the status was read at %s", at.Format(time.RFC3339), readAt.Format(time.RFC3339))
	}

	// Neither the dialer's Broker nor the Broker A paired with shows the notice.
	for _, host := range []*harness.Node{hostB, hostC} {
		lines, err := rdrStatusPostRows(t, host)
		if err != nil {
			t.Fatalf("reading status: %v", err)
		}
		for _, line := range lines {
			if strings.Contains(line, "a dial to this Broker was refused") {
				t.Fatalf("a Broker that is not the target shows the notice %q", line)
			}
		}
	}

	// The notice stays out of list_brokers: a relays item keeps its four fields.
	rusAssertRelayFields(t, opA)
}

// rdrStatusPostRows runs peers-broker status and returns the lines it prints
// after the Relays table rows and before the first blank or ignored: line,
// where a relay's dial-refused notice appears. A table row splits into at least
// as many cells as the header; a notice line, like anything else after the
// rows, does not.
func rdrStatusPostRows(t *testing.T, host *harness.Node) ([]string, error) {
	t.Helper()
	res := host.ExecProgram(t, []string{"/usr/local/bin/peers", "status"}, progname.Broker, nil)
	if res.ExitCode != 0 {
		return nil, fmt.Errorf("peers-broker status exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	lines := strings.Split(res.Stdout, "\n")
	heading := -1
	for i, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "Relays (") {
			heading = i
			break
		}
	}
	if heading < 0 || heading+1 >= len(lines) {
		return nil, fmt.Errorf("the output has no Relays table")
	}
	header := rsCellSeparator.Split(strings.TrimSpace(lines[heading+1]), -1)
	if len(header) == 0 || rsColumn(header, "NAME") < 0 {
		return nil, fmt.Errorf("the Relays table header has no NAME: %v", header)
	}
	i := heading + 2
	for ; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		if trimmed == "" || strings.HasPrefix(trimmed, "ignored:") {
			break
		}
		if len(rsCellSeparator.Split(trimmed, -1)) < len(header) {
			break
		}
	}
	var out []string
	for ; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		if trimmed == "" || strings.HasPrefix(trimmed, "ignored:") {
			break
		}
		out = append(out, trimmed)
	}
	return out, nil
}
