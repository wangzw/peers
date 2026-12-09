//go:build e2e

package e2e

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// admPerSourceLimit is the link server's unauthenticated-connection limit for
// one source.
const admPerSourceLimit = 8

// admPerRelayLimit is the link server's unauthenticated-connection limit for
// one relay (ADR-unauthenticated-connection-limits).
const admPerRelayLimit = 16

// admFirstFrameDeadline is the link's first-frame deadline for an
// unauthenticated connection (internal/link). A connection the link served
// without a first frame closes at that age, so a close that old is the
// deadline, not an eviction.
const admFirstFrameDeadline = 10 * time.Second

// admEvictionMaxAge is the oldest a connection an eviction closes can be. The
// link's deadline counts from its accept, a little before the dialer records
// the join, so a margin below the deadline keeps a deadline close out while the
// eviction the further dial makes, right after since, stays well inside it.
const admEvictionMaxAge = admFirstFrameDeadline - time.Second

// admDialerAgeBudget is how old the oldest held connection may be when the
// further dial starts. The steps after the check (a log read, a key creation
// and a pairing call) measured about a second, so the budget leaves the
// eviction-age filter its remaining seconds as margin.
const admDialerAgeBudget = 4 * time.Second

// TestRelaySourcesPerRelay checks the acceptance of REQ-broker-pairing-043: the
// connections arriving through a relay are one source per relay and dialer tag,
// separate from every direct source, every other relay and every other dialer
// tag at the same relay, and are also counted against a limit per relay;
// pairing attempts that match the pre-provisioned static key count against the
// limits on pairing attempts.
func TestRelaySourcesPerRelay(t *testing.T) {
	t.Parallel()
	t.Run("sources per relay", func(t *testing.T) {
		t.Parallel()
		rsrSourcesPerRelay(t)
	})
	t.Run("fresh tags and the per-relay limit", func(t *testing.T) {
		t.Parallel()
		rsrFreshTagsPerRelayLimit(t)
	})
	t.Run("static key attempts", func(t *testing.T) {
		t.Parallel()
		rsrStaticKeyAttempts(t)
	})
}

// rsrSourcesPerRelay covers the per-source limit, the direct source, the second
// relay and the close of the oldest connection at the limit.
func rsrSourcesPerRelay(t *testing.T) {
	t.Helper()
	c := harness.Up(t, harness.TopoRelay(4, 2))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB", "hostC", "hostD"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay2 := c.StartRelayNode(t, "relay2", harness.RelayNodeSpec{})
	c.TrustCA(t, "relay1", ca.CertPEM())

	relay1.AddUser(t, "bob")
	keyB1, _ := relay1.IssueKey(t, "bob")
	relay1.AddUser(t, "mallory")
	keyM, _ := relay1.IssueKey(t, "mallory")
	relay2.AddUser(t, "bob")
	keyB2, _ := relay2.IssueKey(t, "bob")
	relay2.AddUser(t, "carol")
	keyC, _ := relay2.IssueKey(t, "carol")
	relay1.AddUser(t, "u2")
	keyU2, _ := relay1.IssueKey(t, "u2")

	hostA, hostB, hostC, hostD := c.Node("hostA"), c.Node("hostB"), c.Node("hostC"), c.Node("hostD")
	admStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: keyM, Register: false},
	))
	admStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, "log:\n  level: debug\n"), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: keyB1, Register: true},
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: keyB2, Register: true},
	))
	admStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: keyC, Register: false},
	))
	admStartBroker(t, hostD, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: keyU2, Register: false},
	))
	admWaitRegistered(t, relay1, 1)
	admWaitRegistered(t, relay2, 1)

	opA := admOperator(t, hostA)
	defer opA.End(t)
	opB := admOperator(t, hostB)
	defer opB.End(t)
	opC := admOperator(t, hostC)
	defer opC.End(t)
	opD := admOperator(t, hostD)
	defer opD.End(t)

	// A and B pair directly, so A can re-establish that link by itself.
	key := admCreateKey(t, opB)
	opA.Call(t, "connect_broker", map[string]any{"address": admDirectAddress(c, "hostB"), "key": key.Key}).MustOK(t)
	admWaitConnected(t, hostA, "hostB.peer")
	admWaitConnected(t, hostB, "hostA.peer")

	// A dialer on relay1 holds more connections through R1 than B's per-source
	// limit. B logs source_limit evictions naming R1 as the source.
	relaySource := "relay://" + relay1.Address()
	c.RelayDialerStart(t, "relay1", harness.RelayDialerSpec{
		Relay:  relay1.Address(),
		APIKey: keyM,
		ID:     admRelayID(t, hostB, relay1.Address()),
		Mode:   "hold",
		Hold:   admPerSourceLimit + 4,
	})
	defer c.RelayDialerStop(t, "relay1")
	relayLimits := admSourceLimitCount(t, hostB, relaySource)
	admWaitSourceLimitAtLeast(t, c, "relay1", hostB, relaySource, relayLimits+1)

	// Read the eviction count as the pairings start; they must add at least one
	// more while they run.
	duringPairings := admSourceLimitCount(t, hostB, relaySource)

	// A re-establishes its direct link while the relay source is over its limit.
	c.Cut(t, "hostA", "hostB")
	c.Restore(t)
	admWaitConnected(t, hostA, "hostB.peer")
	admWaitConnected(t, hostB, "hostA.peer")

	// A U2-key Broker (D) pairs with B through R1, a source separate from U1's.
	key = admCreateKey(t, opB)
	opD.Call(t, "connect_broker", map[string]any{"address": admAddressAt(t, key, relay1.Address()), "key": key.Key}).MustOK(t)
	admWaitConnected(t, hostD, "hostB.peer")
	admWaitConnected(t, hostB, "hostD.peer")

	// A Broker pairs with B through R2, whose source is separate from R1.
	key = admCreateKey(t, opB)
	opC.Call(t, "connect_broker", map[string]any{"address": admAddressAt(t, key, relay2.Address()), "key": key.Key}).MustOK(t)
	admWaitConnected(t, hostC, "hostB.peer")
	admWaitConnected(t, hostB, "hostC.peer")

	// The relay source stayed over its limit during the pairings.
	admWaitSourceLimitAtLeast(t, c, "relay1", hostB, relaySource, duringPairings+1)

	// A further dial from a U1-key Broker (A) succeeds, closing the oldest
	// unauthenticated connection of U1's source (REQ-broker-pairing-043). A
	// dialer that holds exactly the limit and does not redial records which
	// connection closed, and the closed one is the oldest of its records.
	sources := admSourceLimitSources(t, hostB)
	if len(sources) != 1 {
		t.Fatalf("the source_limit evictions name %v, want exactly U1's source", sources)
	}
	u1Source := sources[0]
	if tag, ok := strings.CutPrefix(u1Source, relaySource+"#"); !ok || tag == "" {
		t.Fatalf("the source_limit eviction names %q, want U1's dialer tag after %q", u1Source, relaySource+"#")
	}
	c.RelayDialerStop(t, "relay1")
	u1Dialer := harness.RelayDialerSpec{
		Relay: relay1.Address(), APIKey: keyM, ID: admRelayID(t, hostB, relay1.Address()),
		Mode: "hold", Hold: admPerSourceLimit, NoRedial: true, Stagger: 100 * time.Millisecond,
	}
	c.RelayDialerStart(t, "relay1", u1Dialer)
	admWaitDialerOpen(t, c, "relay1", admPerSourceLimit)
	admKeepDialerFull(t, c, "relay1", u1Dialer, admPerSourceLimit)
	beforeFurther := admSourceLimitCount(t, hostB, relaySource)
	since := time.Now()
	further := admCreateKey(t, opB)
	res := opA.Call(t, "connect_broker", map[string]any{"address": admAddressAt(t, further, relay1.Address()), "key": further.Key})
	res.MustOK(t)
	admWaitSourceLimitAtLeast(t, c, "relay1", hostB, relaySource, beforeFurther+1)
	if after := admSourceLimitSources(t, hostB); len(after) != 1 || after[0] != u1Source {
		t.Fatalf("the further dial's eviction names %v, want U1's source %q", after, u1Source)
	}
	admAssertDialerOldestClosed(t, c, "relay1", since)

	// One direct source floods B's listener past the same limit, while a Broker
	// pairs through R1, the separate relay source.
	c.RelayDialerStop(t, "relay1")
	c.StartFlood(t, "hostB", ctl.FloodStartRequest{
		Addr:      "127.0.0.1:17443",
		Sources:   1,
		PerSource: admPerSourceLimit + 4,
	})
	defer c.StopFlood(t, "hostB")
	harness.Eventually(t, harness.EventTimeout, "the direct source passes the per-source limit", func() (bool, string) {
		stats := c.FloodStats(t, "hostB")
		if stats.MaxOpen <= int64(admPerSourceLimit) {
			return false, fmt.Sprintf("the flood held at most %d connections open", stats.MaxOpen)
		}
		if admSourceLimitCount(t, hostB, "127.0.0.2") == 0 {
			return false, "no source_limit eviction for the direct source"
		}
		return true, ""
	})

	// A fresh pairing through R1 succeeds while the direct source is over its
	// limit.
	bFingerprint := admIdentityFingerprint(t, hostB)
	dFingerprint := admIdentityFingerprint(t, hostD)
	admDisconnect(t, opD, hostD, bFingerprint)
	admDisconnect(t, opB, hostB, dFingerprint)
	admWaitUnlisted(t, hostD, bFingerprint)
	admWaitUnlisted(t, hostB, dFingerprint)
	key = admCreateKey(t, opB)
	opD.Call(t, "connect_broker", map[string]any{"address": admAddressAt(t, key, relay1.Address()), "key": key.Key}).MustOK(t)
	admWaitConnected(t, hostD, "hostB.peer")
	admWaitConnected(t, hostB, "hostD.peer")
}

// rsrFreshTagsPerRelayLimit covers the per-relay limit: R1 is a test relay that
// gives every dial a new tag, so no single source reaches the per-source limit,
// and a further connection through it closes the oldest connection of R1's
// busiest tag while R2 and a direct source pair.
func rsrFreshTagsPerRelayLimit(t *testing.T) {
	t.Helper()
	c := harness.Up(t, harness.TopoRelay(4, 2))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB", "hostC", "hostD"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay2 := c.StartRelayNode(t, "relay2", harness.RelayNodeSpec{})
	relay2.AddUser(t, "bob")
	keyB2, _ := relay2.IssueKey(t, "bob")
	relay2.AddUser(t, "carol")
	keyC, _ := relay2.IssueKey(t, "carol")

	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net")}})
	if err != nil {
		t.Fatalf("issuing the test relay certificate: %v", err)
	}
	faulty := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
		Listen:  net.JoinHostPort(c.Addr("relay1", "net"), "39993"),
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
	c.TrustCA(t, "relay1", ca.CertPEM())
	faulty.FreshDialerTags(t, true)

	hostA, hostB, hostC, hostD := c.Node("hostA"), c.Node("hostB"), c.Node("hostC"), c.Node("hostD")
	admStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers))
	admStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, "log:\n  level: debug\n"), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: faulty.Addr(), APIKey: relayKeyOf("b"), Register: true},
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: keyB2, Register: true},
	))
	admStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: keyC, Register: false},
	))
	admStartBroker(t, hostD, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: faulty.Addr(), APIKey: relayKeyOf("d"), Register: false},
	))
	rweWaitRegistered(t, faulty, rsRendezvousID(t, faulty.Addr(), admIdentityFingerprint(t, hostB)))
	admWaitRegistered(t, relay2, 1)

	opA := admOperator(t, hostA)
	defer opA.End(t)
	opB := admOperator(t, hostB)
	defer opB.End(t)
	opC := admOperator(t, hostC)
	defer opC.End(t)

	// Hold more connections through R1 than B's per-relay limit. Each dial has a
	// new tag, so B counts them per relay, not per source.
	relaySource := "relay://" + faulty.Addr()
	c.RelayDialerStart(t, "relay1", harness.RelayDialerSpec{
		Relay:  faulty.Addr(),
		APIKey: relayKeyOf("h"),
		ID:     rsRendezvousID(t, faulty.Addr(), admIdentityFingerprint(t, hostB)),
		Mode:   "hold",
		Hold:   20,
	})
	defer c.RelayDialerStop(t, "relay1")
	harness.Eventually(t, harness.EventTimeout, "the relay source passes the per-relay limit", func() (bool, string) {
		if admRelayLimitCount(t, hostB, relaySource) == 0 {
			return false, "no relay_limit eviction for the relay source"
		}
		return true, ""
	})

	// A direct source and R2 still pair while R1 is over its per-relay limit.
	key := admCreateKey(t, opB)
	opA.Call(t, "connect_broker", map[string]any{"address": admDirectAddress(c, "hostB"), "key": key.Key}).MustOK(t)
	admWaitConnected(t, hostA, "hostB.peer")
	key = admCreateKey(t, opB)
	opC.Call(t, "connect_broker", map[string]any{"address": admAddressAt(t, key, relay2.Address()), "key": key.Key}).MustOK(t)
	admWaitConnected(t, hostC, "hostB.peer")

	// A further connection through R1 succeeds, closing the oldest connection of
	// R1's busiest tag (REQ-broker-pairing-043). A dialer that holds exactly the
	// per-relay limit and does not redial records which connection closed; every
	// dial has its own tag, so the oldest connection is the busiest tag's oldest.
	// The operator session is started before the no-redial dialer, so no slow
	// step sits between the dialer's connections opening and the further dial.
	opD := admOperator(t, hostD)
	defer opD.End(t)
	c.RelayDialerStop(t, "relay1")
	u2Dialer := harness.RelayDialerSpec{
		Relay: faulty.Addr(), APIKey: relayKeyOf("h"),
		ID:   rsRendezvousID(t, faulty.Addr(), admIdentityFingerprint(t, hostB)),
		Mode: "hold", Hold: admPerRelayLimit, NoRedial: true, Stagger: 100 * time.Millisecond,
	}
	c.RelayDialerStart(t, "relay1", u2Dialer)
	admWaitDialerOpen(t, c, "relay1", admPerRelayLimit)
	admKeepDialerFull(t, c, "relay1", u2Dialer, admPerRelayLimit)
	beforeLimit := admRelayLimitCount(t, hostB, relaySource)
	since := time.Now()
	key = admCreateKey(t, opB)
	res := opD.Call(t, "connect_broker", map[string]any{"address": admAddressAt(t, key, faulty.Addr()), "key": key.Key})
	res.MustOK(t)
	harness.Eventually(t, harness.EventTimeout, "the further connection closes one connection of R1", func() (bool, string) {
		got := admRelayLimitCount(t, hostB, relaySource)
		return got == beforeLimit+1, fmt.Sprintf("%d relay_limit evictions, want exactly %d", got, beforeLimit+1)
	})
	admAssertDialerOldestClosed(t, c, "relay1", since)
}

// rsrStaticKeyAttempts covers the static-key attempts per minute: a U1-key
// Broker's attempts through R1 beyond the limit are refused with "try again
// later", while a U2-key Broker pairs with the static key during the minute.
func rsrStaticKeyAttempts(t *testing.T) {
	t.Helper()
	c := harness.Up(t, harness.TopoRelay(3, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB", "hostC"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay.AddUser(t, "bob")
	keyB, _ := relay.IssueKey(t, "bob")
	relay.AddUser(t, "carol")
	keyC, _ := relay.IssueKey(t, "carol")
	rsWaitKeys(t, relay, 2)

	const staticKey = "static-pairing-key-through-a-relay"
	const maxAttempts = 3
	hostB := c.Node("hostB")
	// B does not listen, so the static-key pairings go through R1.
	admStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers,
		"broker:\n  listen: \"\"\n",
		fmt.Sprintf("pairing:\n  static_key: %q\n  max_attempts_per_minute: %d\n", staticKey, maxAttempts)),
		harness.RelayEntriesYAML(harness.RelayEntry{Name: "r", Address: relay.Address(), APIKey: keyB, Register: true}))
	admStartBroker(t, c.Node("hostA"), harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay.Address(), APIKey: keyB, Register: false}))
	admStartBroker(t, c.Node("hostC"), harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay.Address(), APIKey: keyC, Register: false}))
	admWaitRegistered(t, relay, 1)

	opA := admOperator(t, c.Node("hostA"))
	defer opA.End(t)
	opB := admOperator(t, hostB)
	defer opB.End(t)
	opC := admOperator(t, c.Node("hostC"))
	defer opC.End(t)

	key := admCreateKey(t, opB)
	address := admAddressAt(t, key, relay.Address())
	// The limit counts attempts per calendar minute on B's clock. Wait until
	// the minute has enough left that the attempts, the refusal and the U2
	// pairing finish inside it; the attempt sequence measured about three
	// seconds, so the budget leaves a wide margin on a loaded runner.
	const attemptBudget = 30 * time.Second
	for {
		remaining := time.Duration(60-rsrHostEpoch(t, hostB)%60) * time.Second
		if remaining >= attemptBudget {
			break
		}
		time.Sleep(remaining + time.Second)
	}
	attemptMinute := rsrHostEpoch(t, hostB) / 60
	// The U1-key Broker attempts the static key up to the limit within the
	// minute; each attempt succeeds, and the attempt beyond it is refused with
	// "try again later".
	for i := 1; i <= maxAttempts; i++ {
		res := opA.Call(t, "connect_broker", map[string]any{"address": address, "key": staticKey})
		if res.IsError {
			t.Fatalf("attempt %d of %d was refused: %s", i, maxAttempts, res.Text)
		}
		// Drop the pairing so the next attempt is a fresh one.
		admDisconnect(t, opB, hostB, admIdentityFingerprint(t, c.Node("hostA")))
		admDisconnect(t, opA, c.Node("hostA"), admIdentityFingerprint(t, hostB))
	}
	last := opA.Call(t, "connect_broker", map[string]any{"address": address, "key": staticKey})
	if !last.IsError || !strings.Contains(last.Text, "try again later") {
		t.Fatalf("attempt %d returned %q, want it to state %q", maxAttempts+1, last.Text, "try again later")
	}

	// A U2-key Broker pairs with the static key during the same minute.
	res := opC.Call(t, "connect_broker", map[string]any{"address": address, "key": staticKey})
	res.MustOK(t)
	admWaitConnected(t, c.Node("hostC"), "hostB.peer")
	if got := rsrHostEpoch(t, hostB) / 60; got != attemptMinute {
		t.Fatalf("the attempts crossed a minute boundary on hostB despite a %v budget", attemptBudget)
	}
}

// rsrHostEpoch returns the host's clock as Unix seconds; the Broker's
// per-minute pairing attempt limit truncates the same clock into minutes.
func rsrHostEpoch(t *testing.T, host *harness.Node) int64 {
	t.Helper()
	res := host.Exec(t, []string{"date", "+%s"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("reading the clock on the host: exit %d: %s", res.ExitCode, res.Stderr)
	}
	ts, err := strconv.ParseInt(strings.TrimSpace(res.Stdout), 10, 64)
	if err != nil {
		t.Fatalf("reading the clock on the host: %v", err)
	}
	return ts
}

// admRelayLimitCount counts B's relay_limit evictions naming the relay source.
func admRelayLimitCount(t *testing.T, host *harness.Node, relaySource string) int {
	t.Helper()
	needle := []byte(`"source":"`)
	cause := []byte(`"cause":"relay_limit"`)
	n := 0
	for _, line := range bytes.Split(host.BrokerLog(t), []byte("\n")) {
		if !bytes.Contains(line, cause) || !bytes.Contains(line, needle) {
			continue
		}
		if bytes.Contains(line, []byte(relaySource)) {
			n++
		}
	}
	return n
}

// admWaitDialerOpen waits until the test relay dialer on node holds want
// connections open, all recorded.
func admWaitDialerOpen(t *testing.T, c *harness.Cluster, node string, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("the dialer on %s holds %d connections", node, want), func() (bool, string) {
		status := c.RelayDialerStatus(t, node)
		return status.Open == want && len(status.Conns) == want, fmt.Sprintf("open %d, recorded %d", status.Open, len(status.Conns))
	})
}

// admKeepDialerFull restarts the dialer when the link's first-frame deadline
// closed some of its connections during a slow step, or when the oldest held
// connection is older than admDialerAgeBudget, so the further dial always finds
// a full, fresh source to evict from. A correct product's run passes however
// long the steps took.
func admKeepDialerFull(t *testing.T, c *harness.Cluster, nodeName string, spec harness.RelayDialerSpec, want int) {
	t.Helper()
	status := c.RelayDialerStatus(t, nodeName)
	var oldest time.Time
	for _, conn := range status.Conns {
		if !conn.ClosedAt.IsZero() {
			continue
		}
		if oldest.IsZero() || conn.OpenedAt.Before(oldest) {
			oldest = conn.OpenedAt
		}
	}
	if status.Open == want && (oldest.IsZero() || time.Since(oldest) <= admDialerAgeBudget) {
		return
	}
	c.RelayDialerStop(t, nodeName)
	c.RelayDialerStart(t, nodeName, spec)
	admWaitDialerOpen(t, c, nodeName, want)
}

// admAssertDialerOldestClosed waits until exactly one connection the dialer
// opened closed after since by an eviction, and checks that it is the oldest it
// still held when the further dial arrived. A close at the link's first-frame
// deadline is not an eviction and is not counted, so a slow step that lets the
// deadline fire does not change the result.
func admAssertDialerOldestClosed(t *testing.T, c *harness.Cluster, node string, since time.Time) {
	t.Helper()
	victim := ""
	var victimAt time.Time
	for _, conn := range c.RelayDialerStatus(t, node).Conns {
		if conn.OpenedAt.After(since) {
			continue
		}
		if !conn.ClosedAt.IsZero() && !conn.ClosedAt.After(since) {
			continue
		}
		if victim == "" || conn.OpenedAt.Before(victimAt) {
			victim = conn.ID
			victimAt = conn.OpenedAt
		}
	}
	if victim == "" {
		t.Fatal("the dialer held no connection when the further dial arrived")
	}
	harness.Eventually(t, harness.EventTimeout, "the further dial closes one of the dialer's connections", func() (bool, string) {
		closed := 0
		closedID := ""
		for _, conn := range c.RelayDialerStatus(t, node).Conns {
			if !conn.ClosedAt.After(since) {
				continue
			}
			if conn.ClosedAt.Sub(conn.OpenedAt) >= admEvictionMaxAge {
				continue
			}
			closed++
			closedID = conn.ID
		}
		if closed != 1 {
			return false, fmt.Sprintf("%d connections closed after the further dial, want 1", closed)
		}
		if closedID != victim {
			return false, fmt.Sprintf("the connection that closed is %s; the oldest the dialer held is %s", closedID, victim)
		}
		return true, ""
	})
}

// The shared helpers of TestRelaySourcesPerRelay's subtests.

func admOperator(t *testing.T, host *harness.Node) *harness.Session {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

func admCreateKey(t *testing.T, session *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := session.Call(t, "create_pairing_key", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func admAddressAt(t *testing.T, key mcpserver.CreatePairingKeyOut, relayAddr string) string {
	t.Helper()
	want := "relay://" + relayAddr + "/"
	for _, address := range key.Addresses {
		if strings.Contains(address, want) {
			return address
		}
	}
	t.Fatalf("the pairing key shows no address at %s: %v", relayAddr, key.Addresses)
	return ""
}

func admDirectAddress(c *harness.Cluster, host string) string {
	return net.JoinHostPort(c.Addr(host, "net"), "17443")
}

func admWaitConnected(t *testing.T, host *harness.Node, alias string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the link to "+alias+" is connected", func() (bool, string) {
		resp, detail := host.Oracle().ListBrokers(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, broker := range resp.GetBrokers() {
			if broker.GetAlias() == alias && broker.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return true, ""
			}
		}
		return false, "the peer is not connected"
	})
}

func admSourceLimitCount(t *testing.T, host *harness.Node, source string) int {
	t.Helper()
	needle := []byte(`"source":"` + source)
	cause := []byte(`"cause":"source_limit"`)
	n := 0
	for _, line := range bytes.Split(host.BrokerLog(t), []byte("\n")) {
		if bytes.Contains(line, needle) && bytes.Contains(line, cause) {
			n++
		}
	}
	return n
}

func admWaitSourceLimitAtLeast(t *testing.T, c *harness.Cluster, dialerNode string, host *harness.Node, source string, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the source "+source+" passes the per-source limit", func() (bool, string) {
		got := admSourceLimitCount(t, host, source)
		status := c.RelayDialerStatus(t, dialerNode)
		return got >= want, fmt.Sprintf("%d source_limit evictions for this source, want %d; dialer open=%d; evicted sources: %v", got, want, status.Open, admSourceLimitSources(t, host))
	})
}

func admSourceLimitSources(t *testing.T, host *harness.Node) []string {
	t.Helper()
	cause := []byte(`"cause":"source_limit"`)
	prefix := []byte(`"source":"`)
	seen := map[string]bool{}
	for _, line := range bytes.Split(host.BrokerLog(t), []byte("\n")) {
		at := bytes.Index(line, prefix)
		if at < 0 || !bytes.Contains(line, cause) {
			continue
		}
		rest := line[at+len(prefix):]
		end := bytes.IndexByte(rest, '"')
		if end < 0 {
			continue
		}
		seen[string(rest[:end])] = true
	}
	out := make([]string, 0, len(seen))
	for source := range seen {
		out = append(out, source)
	}
	sort.Strings(out)
	return out
}

func admDisconnect(t *testing.T, session *harness.Session, host *harness.Node, fingerprint string) {
	t.Helper()
	alias := ""
	resp, detail := host.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("listing Brokers: %s", detail.GetMessage())
	}
	for _, broker := range resp.GetBrokers() {
		if hex.EncodeToString(broker.GetFingerprint()) == fingerprint {
			alias = broker.GetAlias()
			break
		}
	}
	if alias == "" {
		t.Fatalf("the Broker does not list the peer %s", fingerprint)
	}
	session.Call(t, "disconnect_broker", map[string]any{"broker": alias}).MustOK(t)
}

func admWaitUnlisted(t *testing.T, host *harness.Node, fingerprint string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the Broker drops the peer", func() (bool, string) {
		if admLists(t, host, fingerprint) {
			return false, "the peer is still listed"
		}
		return true, ""
	})
}
