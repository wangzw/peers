//go:build e2e

package relayreg

import (
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// synRejectSeq numbers the SYN-reject rules so an undo deletes exactly its own.
var synRejectSeq atomic.Uint64

// rejectRelaySYNs rejects inbound TCP SYNs to the relay's port with a TCP
// reset, so a Broker sees the relay as unreachable while established legs stay
// up. The undo is idempotent and also runs from the test cleanup.
func rejectRelaySYNs(t *testing.T, c *harness.Cluster, rn *harness.RelayNode) (undo func(), rejected func() int64) {
	t.Helper()
	port := relayPortNumber(t, rn)
	comment := fmt.Sprintf("e2e-relayreg-reject-syn-%d", synRejectSeq.Add(1))
	c.Root(t, rn.Node(), "iptables", "-I", "INPUT", "1", "-p", "tcp", "--dport", fmt.Sprint(port), "--syn",
		"-m", "comment", "--comment", comment, "-j", "REJECT", "--reject-with", "tcp-reset")

	var once sync.Once
	undo = func() {
		once.Do(func() {
			_, _ = c.RootOK(t, rn.Node(), "iptables", "-D", "INPUT", "-p", "tcp", "--dport", fmt.Sprint(port), "--syn",
				"-m", "comment", "--comment", comment, "-j", "REJECT", "--reject-with", "tcp-reset")
		})
	}
	t.Cleanup(undo)

	// The reject rule itself counts the SYNs it turned away; a counting rule of
	// its own would have to terminate the chain and would hide this one.
	rejected = func() int64 {
		for _, line := range strings.Split(c.Root(t, rn.Node(), "iptables", "-nvx", "-L", "INPUT"), "\n") {
			if !strings.Contains(line, comment) {
				continue
			}
			fields := strings.Fields(line)
			if len(fields) < 1 {
				t.Fatalf("the reject rule line has no packet count: %q", line)
			}
			var count int64
			if _, err := fmt.Sscan(fields[0], &count); err != nil {
				t.Fatalf("parsing the reject rule's packet count %q: %v", fields[0], err)
			}
			return count
		}
		t.Fatalf("the reject rule %q is missing", comment)
		return 0
	}
	return undo, rejected
}

// checkBackoff checks that wait lies in [base - 100ms, 1.5base + max(1s, base/4)].
func checkBackoff(t *testing.T, what string, wait, base time.Duration) {
	t.Helper()
	low := base - 100*time.Millisecond
	high := time.Duration(float64(base)*1.5) + max(time.Second, base/4)
	if wait < low || wait > high {
		t.Errorf("%s is %s, want it within [%s, %s] for base %s", what, wait, low, high, base)
	}
}

// probeJoined checks that a dial to broker's rendezvous id is joined.
func probeJoined(t *testing.T, c *harness.Cluster, rn *harness.RelayNode, broker *harness.Node, key string) {
	t.Helper()
	id, err := relayaddr.ID(rn.Address(), brokerFingerprint(t, broker))
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	res := c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: id, Timeout: harness.EventTimeout,
	})
	if res.Answer != "joined" {
		t.Errorf("a dial naming %s answered %q, want joined", id, res.Answer)
	}
}

// TestREQRelay012_ReconnectsWithoutUserAction checks that a Broker re-registers
// after a relay restart and after a cut, and that a dial reaches it again.
func TestREQRelay012_ReconnectsWithoutUserAction(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
		BrokerConfig: map[string]string{"hostA": fastReconnect},
	})
	rn := rc.relay(t, "relay1")
	hostA := rc.broker(t, "hostA")
	key := rc.key(t, "relay1", "alice")
	waitRelayState(t, hostA, "home", "registered", "")

	rn.Restart(t)
	waitRelayState(t, hostA, "home", "registered", "")
	probeJoined(t, rc.c, rn, hostA, key)

	rc.c.Cut(t, "hostA", "relay1")
	rc.c.Restore(t)
	waitRelayState(t, hostA, "home", "registered", "")
	probeJoined(t, rc.c, rn, hostA, key)
}

// TestREQRelay030_WaitGrowsToReconnectMax checks the waits between registration
// attempts: they start at reconnect_min, grow to reconnect_max and stay there,
// and start at reconnect_min again after the backoff resets.
func TestREQRelay030_WaitGrowsToReconnectMax(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	c.TrustCA(t, "hostA", c.CA(t).CertPEM())
	rn.AddUser(t, "alice")
	key, _ := rn.IssueKey(t, "alice")
	hostA := c.Node("hostA")
	from := c.Addr("hostA", "net")

	entryYAML := harness.ConfigYAML(fastReconnect, harness.RelayEntriesYAML(rn.Entry("home", key, true, false)))
	var arrivals []time.Time
	for attempt := 1; attempt <= 3 && arrivals == nil; attempt++ {
		stop := c.Capture(t, "relay1", relayPortNumber(t, rn))
		undo, counter := rejectRelaySYNs(t, c, rn)
		if attempt > 1 {
			// A fresh Broker starts its backoff at reconnect_min, as at the
			// first attempt; draining a reset would fold the reset's own
			// detection delay into the first wait.
			hostA.StopBroker(t, syscall.SIGTERM)
		}
		mustStartBroker(t, hostA, entryYAML)
		harness.Eventually(t, harness.EventTimeout, "six registration attempts", func() (bool, string) {
			return counter() >= 6, fmt.Sprintf("%d SYNs", counter())
		})
		pcap := stop()
		counted := counter()
		captured := synArrivals(t, pcap, from, relayPortNumber(t, rn))
		undo()
		// The capture is complete only when it holds every SYN the reject rule
		// counted; a dropped packet would otherwise shift the waits.
		if int64(len(captured)) == counted {
			arrivals = captured
			continue
		}
		t.Logf("attempt %d: captured %d SYNs, the reject rule counted %d; retrying with a fresh Broker",
			attempt, len(captured), counted)
	}
	if arrivals == nil {
		t.Fatalf("three captures each missed a SYN the reject rule counted")
	}
	waits := arrivalWaits(arrivals)
	// The base doubles from reconnect_min to reconnect_max and stays there; the
	// offset drawn for each wait makes consecutive waits non-monotonic.
	bases := []time.Duration{time.Second, 2 * time.Second}
	for i, wait := range waits {
		base := reconnectMax
		if i < len(bases) {
			base = bases[i]
		}
		checkBackoff(t, fmt.Sprintf("wait %d", i), wait, base)
	}

	waitRelayState(t, hostA, "home", "registered", "")
	probeJoined(t, c, rn, hostA, key)

	// Blocking the relay again and resetting the registration connection resets
	// the backoff: the first wait is reconnect_min again. A capture that misses
	// the single SYN is retried from a fresh registration.
	var firstWait time.Duration
	for attempt := 1; attempt <= 3 && firstWait == 0; attempt++ {
		waitRelayState(t, hostA, "home", "registered", "")
		stop := c.Capture(t, "relay1", relayPortNumber(t, rn))
		undo, counter := rejectRelaySYNs(t, c, rn)
		conns := c.Conns(t, "hostA", rn.Address())
		if len(conns) == 0 {
			t.Fatalf("the Broker has no established connection to the relay")
		}
		resetAt := time.Now()
		c.ResetConn(t, "hostA", conns[0])
		harness.Eventually(t, harness.EventTimeout, "a registration attempt after the reset", func() (bool, string) {
			return counter() >= 1, fmt.Sprintf("%d SYNs", counter())
		})
		resetPcap := stop()
		resetCounted := counter()
		resetArrivals := synArrivals(t, resetPcap, from, relayPortNumber(t, rn))
		undo()
		// The capture is complete only when it holds the SYN the reject rule
		// counted; a dropped packet would otherwise misreport the wait.
		if int64(len(resetArrivals)) == resetCounted {
			firstWait = resetArrivals[0].Sub(resetAt)
			continue
		}
		t.Logf("reset attempt %d: captured %d SYNs, the reject rule counted %d; retrying",
			attempt, len(resetArrivals), resetCounted)
	}
	if firstWait == 0 {
		t.Fatalf("three reset captures each missed the SYN the reject rule counted")
	}
	checkBackoff(t, "the first wait after the reset", firstWait, time.Second)
}

// TestREQRelay031_RestartSpreadsFirstAttempts checks that four Brokers whose
// registrations are lost by a relay restart spread their first attempts.
func TestREQRelay031_RestartSpreadsFirstAttempts(t *testing.T) {
	const spreadProfile = `link:
  reconnect_min: 4s
  reconnect_max: 8s
`
	nodes := []string{"hostA", "hostB", "hostC", "hostD"}
	entries := map[string][]relayUserEntry{}
	config := map[string]string{}
	for _, nodeName := range nodes {
		entries[nodeName] = []relayUserEntry{{Relay: "relay1", User: "alice", Name: "home", Register: true}}
		config[nodeName] = spreadProfile
	}
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers:      4,
		Relays:       1,
		Users:        map[string][]string{"relay1": {"alice"}},
		UserEntries:  entries,
		BrokerConfig: config,
	})
	rn := rc.relay(t, "relay1")
	waitAllRegistered := func() {
		for _, nodeName := range nodes {
			waitRelayState(t, rc.broker(t, nodeName), "home", "registered", "")
		}
	}
	waitAllRegistered()

	// tcpdump on the relay node may drop a SYN under load. Each restart
	// draws a fresh offset for every Broker, so an incomplete capture
	// restarts the relay again; a complete one, with as many SYNs in the
	// capture as the counter counted, decides.
	for attempt := 1; attempt <= 3; attempt++ {
		stop := rc.c.Capture(t, "relay1", relayPortNumber(t, rn))
		counters := make([]func() int64, len(nodes))
		for i, nodeName := range nodes {
			counters[i] = rc.c.SYNCounter(t, "relay1", harness.Inbound, rc.c.Addr(nodeName, "net"), relayPortNumber(t, rn))
		}
		rn.Restart(t)
		harness.Eventually(t, harness.EventTimeout, "every Broker's first attempt", func() (bool, string) {
			for i, nodeName := range nodes {
				if counters[i]() == 0 {
					return false, nodeName + " has no SYN"
				}
			}
			return true, ""
		})
		pcap := stop()
		firsts := make([]time.Time, len(nodes))
		complete := true
		for i, nodeName := range nodes {
			arrivals := synArrivals(t, pcap, rc.c.Addr(nodeName, "net"), relayPortNumber(t, rn))
			counted := counters[i]()
			if int64(len(arrivals)) != counted {
				t.Logf("attempt %d: %s: captured %d SYNs, the counter counted %d; the capture is incomplete",
					attempt, nodeName, len(arrivals), counted)
				complete = false
				break
			}
			firsts[i] = arrivals[0]
		}
		if !complete {
			waitAllRegistered()
			continue
		}
		first, last := firsts[0], firsts[0]
		for _, at := range firsts[1:] {
			if at.Before(first) {
				first = at
			}
			if at.After(last) {
				last = at
			}
		}
		if spread := last.Sub(first); spread <= 50*time.Millisecond {
			t.Errorf("the first attempts are spread by %s, want more than 50ms", spread)
		}
		return
	}
	t.Fatalf("three restarts yielded no capture holding all four first attempts")
}

// TestREQRelay032_RefusalRetryAfterBoundsWaits checks that a registration
// refused for the user's attempt rate waits at least the stated retry time, and
// at least reconnect_max when the stated time is shorter. Only USER_LIMIT
// refusals carry retry_after_ms; a BAD_REQUEST refusal is outside the protocol
// and the Broker ignores its wait as unreachable.
func TestREQRelay032_RefusalRetryAfterBoundsWaits(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 2))
	c.TrustCA(t, "hostA", c.CA(t).CertPEM())
	leaf, err := c.CA(t).Issue(node.LeafOptions{Hosts: []string{c.Addr("relay2", "net"), "relay2"}})
	if err != nil {
		t.Fatalf("issuing the relay leaf: %v", err)
	}
	faulty := c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen: ":17444", CertPEM: leaf.CertPEM, KeyPEM: leaf.KeyPEM,
	})
	const retry = 6 * time.Second
	faulty.Refuse(t, "register", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, retry)
	addr := net.JoinHostPort(c.Addr("relay2", "net"), "17444")
	hostA := c.Node("hostA")
	mustStartBroker(t, hostA, harness.ConfigYAML(fastReconnect, harness.RelayEntriesYAML(harness.RelayEntry{
		Name: "home", Address: addr, APIKey: "prk_relayreg_retry_after", Fingerprint: leaf.Fingerprint, Register: true,
	})))

	legs := waitLegs(t, faulty, 2)
	checkBackoff(t, "the wait after a retry_after longer than reconnect_max", legs[1].At.Sub(legs[0].At), max(retry, reconnectMax))

	faulty.Refuse(t, "register", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, time.Second)
	before := waitLegs(t, faulty, len(legs)+2)
	checkBackoff(t, "the wait after a retry_after shorter than the backoff",
		before[len(before)-1].At.Sub(before[len(before)-2].At), reconnectMax)
}

// TestREQRelay033_UserRegistrationLimitWaits checks that a Broker refused
// because its relay user's registration limit is reached waits reconnect_max
// between attempts.
func TestREQRelay033_UserRegistrationLimitWaits(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		RelayConfig: map[string]string{"relay1": `user_limits:
  alice:
    registrations: 1
`},
		BrokerConfig: map[string]string{"hostA": fastReconnect, "hostB": fastReconnect},
	})
	rn := rc.relay(t, "relay1")
	hostA, hostB := rc.broker(t, "hostA"), rc.broker(t, "hostB")
	rn.AddUser(t, "alice")
	first, _ := rn.IssueKey(t, "alice")
	second, _ := rn.IssueKey(t, "alice")
	setRelayEntry(t, hostA, rn.Entry("home", first, true, false))
	waitRelayState(t, hostA, "home", "registered", "")
	setRelayEntry(t, hostB, rn.Entry("home", second, true, false))

	source := rc.c.Addr("hostB", "net") + ":"
	waits := refusedWaits(t, rn, source, 3)
	for i, wait := range waits {
		checkBackoff(t, fmt.Sprintf("refused wait %d", i), wait, reconnectMax)
	}
}

// TestREQRelay033_CertificateFailureWaits checks that an unverifiable relay
// certificate makes every wait between attempts reconnect_max.
func TestREQRelay033_CertificateFailureWaits(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 2))
	c.TrustCA(t, "hostA", c.CA(t).CertPEM())
	untrusted, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("creating the untrusted authority: %v", err)
	}
	leaf, err := untrusted.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay2", "net"), "relay2"}})
	if err != nil {
		t.Fatalf("issuing the untrusted leaf: %v", err)
	}
	faulty := c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen: ":17444", CertPEM: leaf.CertPEM, KeyPEM: leaf.KeyPEM,
	})
	addr := net.JoinHostPort(c.Addr("relay2", "net"), "17444")
	mustStartBroker(t, c.Node("hostA"), harness.ConfigYAML(fastReconnect, harness.RelayEntriesYAML(harness.RelayEntry{
		Name: "home", Address: addr, APIKey: "prk_relayreg_cert_wait", Register: true,
	})))

	legs := waitLegs(t, faulty, 4)
	for i := 1; i < len(legs); i++ {
		checkBackoff(t, fmt.Sprintf("certificate-failure wait %d", i), legs[i].At.Sub(legs[i-1].At), reconnectMax)
	}
}

// arrivalWaits returns the waits between consecutive arrivals.
func arrivalWaits(arrivals []time.Time) []time.Duration {
	waits := make([]time.Duration, 0, len(arrivals)-1)
	for i := 1; i < len(arrivals); i++ {
		waits = append(waits, arrivals[i].Sub(arrivals[i-1]))
	}
	return waits
}

// waitLegs waits until the faulty relay accepted at least count legs and
// returns them.
func waitLegs(t *testing.T, f *harness.FaultyRelay, count int) []harness.FaultyRelayLeg {
	t.Helper()
	var legs []harness.FaultyRelayLeg
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("%d legs at the faulty relay", count), func() (bool, string) {
		legs = f.Legs(t)
		return len(legs) >= count, fmt.Sprintf("%d legs", len(legs))
	})
	return legs
}

// refusedWaits waits until count refused records from source appear in the
// relay's connection log and returns the waits between them.
func refusedWaits(t *testing.T, rn *harness.RelayNode, source string, count int) []time.Duration {
	t.Helper()
	var records []harness.RelayConnRecord
	harness.Eventually(t, 3*harness.EventTimeout, fmt.Sprintf("%d refused records from %s", count, source), func() (bool, string) {
		all, _ := rn.ConnLog(t)
		records = records[:0]
		for _, record := range all {
			if record.Kind == "refused" && strings.HasPrefix(record.Source, source) {
				records = append(records, record)
			}
		}
		return len(records) >= count, fmt.Sprintf("%d refused records", len(records))
	})
	waits := make([]time.Duration, 0, len(records)-1)
	for i := 1; i < len(records); i++ {
		waits = append(waits, records[i].Time.Sub(records[i-1].Time))
	}
	return waits
}
