//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	rpkRelayName = "r"
	// rpkProbeBound bounds the wait for the direct probe to move a relayed link
	// to direct within one interval: the interval (one minute in TestRelayLinkPaths),
	// one probe's dial of a direct address (link.dial_timeout, the longest a
	// successful probe spends before the link changes), one list_brokers poll
	// (HandlerRPCPollBound), and the project-wide three-second margin.
	rpkProbeBound = time.Minute + harness.FastDialTimeout + harness.HandlerRPCPollBound + 3*time.Second
	// rpkDivisor divides link.direct_probe_interval in the test build, so the
	// default five minutes takes effect as 9.375 seconds.
	rpkDivisor = 32
	// rpkOffWindow is the default interval at the test's divisor plus today's
	// twenty-second margin. An implementation that treated 0 as the default
	// interval would probe at 9.375 s and be observed inside this window.
	rpkOffWindow = 5*time.Minute/rpkDivisor + 20*time.Second
)

// rpkStartBroker starts a Broker with env added to its environment and the
// given relays.yaml written before it starts.
func rpkStartBroker(t *testing.T, host *harness.Node, config string, env map[string]string, relays ...string) {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: strings.Join(relays, ""), Env: env})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

// TestRelayLinkPaths checks the path a peer link takes: direct first, relayed
// once the direct path is blocked even with the dialer's registration off, and
// back to direct within one direct probe interval once the path is restored.
// Both list_brokers and the PATH column of peers broker list are checked.
func TestRelayLinkPaths(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(3, 1))
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB", "hostC"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay.AddUser(t, "alice")
	aKey, _ := relay.IssueKey(t, "alice")
	relay.AddUser(t, "carol")
	cKey, _ := relay.IssueKey(t, "carol")
	rsWaitKeys(t, relay, 2)

	hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
	// A dials through the relay with its registration there set off.
	rstStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers,
		"link:\n  direct_probe_interval: 1m\n"),
		harness.RelayEntriesYAML(harness.RelayEntry{Name: rpkRelayName, Address: relay.Address(), APIKey: aKey, Register: false}))
	rstStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers))
	rstStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		relay.Entry(rpkRelayName, cKey, true)))
	rsWaitRegistered(t, relay, 1)

	opA := rstOperator(t, hostA)
	defer opA.End(t)
	opB := rstOperator(t, hostB)
	defer opB.End(t)
	opC := rstOperator(t, hostC)
	defer opC.End(t)

	// REQ-broker-config-074: a Broker with the default configuration reads the
	// interval as five minutes.
	r := opB.Call(t, "get_config", map[string]any{"key": "link.direct_probe_interval"})
	r.MustOK(t)
	cfg, err := harness.Decode[mcpserver.GetConfigOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding get_config: %v", err)
	}
	if len(cfg.Entries) != 1 || cfg.Entries[0].Value != "5m" {
		t.Fatalf("link.direct_probe_interval = %+v, want 5m", cfg.Entries)
	}

	// A pairs with B directly.
	keyB := rstCreateKey(t, opB)
	r = opA.Call(t, "connect_broker", map[string]any{"address": rstDirectAddress(t, keyB), "key": keyB.Key})
	r.MustOK(t)
	rpkWaitPath(t, harness.EventTimeout, opA, "hostB.peer", "direct", "")
	rpkWaitPathList(t, harness.EventTimeout, hostA, "hostB.peer", "direct")

	// With the direct path to C blocked, A's dial goes through the relay even
	// though A's registration there is off.
	keyC := rstCreateKey(t, opC)
	undo := c.BlockPair(t, "hostA", "hostC")
	r = opA.Call(t, "connect_broker", map[string]any{"address": rstRelayAddress(t, keyC), "key": keyC.Key})
	r.MustOK(t)
	rpkWaitPath(t, harness.EventTimeout, opA, "hostC.peer", "relayed", relay.Address())
	rpkWaitPathList(t, harness.EventTimeout, hostA, "hostC.peer", "relay "+relay.Address())

	// Unblocking the direct path moves the relayed link to direct within one
	// interval.
	undo()
	rpkWaitPath(t, rpkProbeBound, opA, "hostC.peer", "direct", "")
	rpkWaitPathList(t, rpkProbeBound, hostA, "hostC.peer", "direct")
}

// TestRelayDirectProbeOff checks REQ-broker-config-094: with the direct probe
// interval at 0, a relayed link stays relayed after the direct path is restored,
// observed past five minutes.
func TestRelayDirectProbeOff(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay.AddUser(t, "alice")
	aKey, _ := relay.IssueKey(t, "alice")
	relay.AddUser(t, "bob")
	bKey, _ := relay.IssueKey(t, "bob")
	rsWaitKeys(t, relay, 2)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	rpkStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers,
		"link:\n  direct_probe_interval: 0\n"),
		map[string]string{"PEERS_TEST_LINK_WAIT_DIVISOR": fmt.Sprint(rpkDivisor)},
		harness.RelayEntriesYAML(harness.RelayEntry{Name: rpkRelayName, Address: relay.Address(), APIKey: aKey, Register: false}))
	rstStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		relay.Entry(rpkRelayName, bKey, true)))
	rsWaitRegistered(t, relay, 1)

	opA := rstOperator(t, hostA)
	defer opA.End(t)
	opB := rstOperator(t, hostB)
	defer opB.End(t)

	key := rstCreateKey(t, opB)
	undo := c.BlockPair(t, "hostA", "hostB")
	r := opA.Call(t, "connect_broker", map[string]any{"address": rstRelayAddress(t, key), "key": key.Key})
	r.MustOK(t)
	rpkWaitPath(t, harness.EventTimeout, opA, "hostB.peer", "relayed", relay.Address())
	rpkWaitPathList(t, harness.EventTimeout, hostA, "hostB.peer", "relay "+relay.Address())

	undo()
	// Observe past five minutes: the relayed link must not move to direct.
	deadline := time.Now().Add(rpkOffWindow)
	for {
		if state := rpkPathState(t, opA, "hostB.peer", "relayed", relay.Address()); state != "" {
			t.Fatalf("more than five minutes after the direct path returned, %s", state)
		}
		if state := rpkPathListState(t, hostA, "hostB.peer", "relay "+relay.Address()); state != "" {
			t.Fatalf("more than five minutes after the direct path returned, %s", state)
		}
		if !time.Now().Before(deadline) {
			return
		}
		time.Sleep(10 * time.Second)
	}
}

// rpkWaitPath waits until list_brokers shows alias with the link path, and, for
// a relayed link, through relayAddr. bound is the caller's: a probe-driven move
// uses rpkProbeBound, any other wait harness.EventTimeout.
func rpkWaitPath(t *testing.T, bound time.Duration, session *harness.Session, alias, path, relayAddr string) {
	t.Helper()
	harness.EventuallyPoll(t, bound, "the link to "+alias+" is "+path, func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, session, deadline)
		if err != nil {
			return false, err.Error()
		}
		state := rpkPathStateOf(out, alias, path, relayAddr)
		return state == "", state
	})
}

// rpkPathState is rpkWaitPath's one-shot form.
func rpkPathState(t *testing.T, session *harness.Session, alias, path, relayAddr string) string {
	t.Helper()
	r := session.Call(t, "list_brokers", nil)
	if r.IsError {
		return r.Text
	}
	out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
	if err != nil {
		return "decoding list_brokers: " + err.Error()
	}
	return rpkPathStateOf(out, alias, path, relayAddr)
}

func rpkPathStateOf(out mcpserver.ListBrokersOut, alias, path, relayAddr string) string {
	for _, broker := range out.Brokers {
		if broker.Alias != alias {
			continue
		}
		if broker.Status != "connected" {
			return "status is " + broker.Status
		}
		if broker.LinkPath != path {
			return fmt.Sprintf("link_path is %q, want %q", broker.LinkPath, path)
		}
		if path == "relayed" && relayAddr != "" && broker.RelayAddress != relayAddr {
			return fmt.Sprintf("relay_address is %q, want %q", broker.RelayAddress, relayAddr)
		}
		return ""
	}
	return alias + " is not listed"
}

// rpkWaitPathList waits until peers broker list shows alias with path in PATH.
// bound is the caller's: a probe-driven move uses rpkProbeBound, any other wait
// harness.EventTimeout.
func rpkWaitPathList(t *testing.T, bound time.Duration, host *harness.Node, alias, path string) {
	t.Helper()
	harness.Eventually(t, bound, "peers broker list shows "+alias+" as "+path, func() (bool, string) {
		state := rpkPathListState(t, host, alias, path)
		return state == "", state
	})
}

func rpkPathListState(t *testing.T, host *harness.Node, alias, path string) string {
	t.Helper()
	res := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "list"}, nil)
	if res.ExitCode != 0 {
		return fmt.Sprintf("peers broker list exited %d: %s", res.ExitCode, res.Stderr)
	}
	header, rows, ok := sdSplitTable(res.Stdout)
	if !ok {
		return "the output is not a table"
	}
	pathAt := sdColumnIndex(header, "PATH")
	if pathAt < 0 {
		return fmt.Sprintf("the table has no PATH column: %v", header)
	}
	row := sdRowByAlias(header, rows, alias)
	if row == nil {
		return "no row for " + alias
	}
	if row[pathAt] != path {
		return fmt.Sprintf("PATH is %q, want %q", row[pathAt], path)
	}
	return ""
}
