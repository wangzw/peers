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
	entryYAML := harness.ConfigYAML(fastReconnect, harness.RelayEntriesYAML(rn.Entry("home", key, true, false)))

	// Replace the relay with a recorder that accepts each registration attempt,
	// records its arrival and closes it before the TLS handshake. The Broker
	// reports a connection closed before the handshake as "relay unreachable",
	// a registration failure under the growing wait, not one of the failures
	// REQ-relay-033 and REQ-relay-034 cover.
	rn.Stop(t, syscall.SIGTERM)
	recorder := startAttemptRecorder(t, c, rn)
	mustStartBroker(t, hostA, entryYAML)
	attempts := waitLegs(t, recorder, 6)[:6]
	waits := legWaits(attempts)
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

	// A successful registration resets the backoff: after the relay is put back
	// and the Broker registers, replacing it with the recorder again makes the
	// first wait reconnect_min.
	recorder.Stop(t)
	start := rn.Start(t)
	if !start.Running {
		t.Fatalf("the relay did not start again: exit code %d: %s", start.ExitCode, start.StderrLast)
	}
	waitRelayState(t, hostA, "home", "registered", "")
	probeJoined(t, c, rn, hostA, key)

	rn.Stop(t, syscall.SIGTERM)
	stoppedAt := time.Now()
	recorder = startAttemptRecorder(t, c, rn)
	first := waitLegs(t, recorder, 1)
	checkBackoff(t, "the first wait after the reset", first[0].At.Sub(stoppedAt), time.Second)
}

// startAttemptRecorder starts a recorder at the relay's address and port. It
// accepts every connection, records its arrival time and closes it before the
// TLS handshake, so each registration attempt is counted once without a packet
// capture or a firewall rule.
func startAttemptRecorder(t *testing.T, c *harness.Cluster, rn *harness.RelayNode) *harness.FaultyRelay {
	t.Helper()
	leaf, err := c.CA(t).Issue(node.LeafOptions{Hosts: []string{rn.Node(), c.Addr(rn.Node(), "net")}})
	if err != nil {
		t.Fatalf("issuing the recorder's certificate: %v", err)
	}
	recorder := c.StartFaultyRelay(t, rn.Node(), harness.FaultyRelaySpec{
		Listen:  net.JoinHostPort("", fmt.Sprint(relayPortNumber(t, rn))),
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
	recorder.CloseAtAccept(t, true)
	return recorder
}

// legWaits returns the waits between consecutive accepted connections.
func legWaits(legs []harness.FaultyRelayLeg) []time.Duration {
	waits := make([]time.Duration, 0, len(legs)-1)
	for i := 1; i < len(legs); i++ {
		waits = append(waits, legs[i].At.Sub(legs[i-1].At))
	}
	return waits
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

	restartAt := time.Now()
	rn.Restart(t)
	waitAllRegistered()

	// The relay records one line per registration leg as it closes, and the
	// duration starts at accept, so time - duration is when the attempt reached
	// the relay. Stopping the relay closes the new legs and writes their lines.
	rn.Stop(t, syscall.SIGTERM)
	records, _ := rn.ConnLog(t)
	byAddress := make(map[string]string, len(nodes))
	for _, nodeName := range nodes {
		byAddress[rc.c.Addr(nodeName, "net")] = nodeName
	}
	firsts := make(map[string]time.Time, len(nodes))
	for _, record := range records {
		if record.Kind != "registration" {
			continue
		}
		at := record.Time.Add(-record.Duration)
		if !at.After(restartAt) {
			continue
		}
		address, _, err := net.SplitHostPort(record.Source)
		if err != nil {
			continue
		}
		if ip := net.ParseIP(address); ip != nil {
			if v4 := ip.To4(); v4 != nil {
				address = v4.String()
			}
		}
		nodeName, ok := byAddress[address]
		if !ok {
			continue
		}
		if prev, ok := firsts[nodeName]; !ok || at.Before(prev) {
			firsts[nodeName] = at
		}
	}
	if len(firsts) != len(nodes) {
		t.Fatalf("the relay's log holds a first attempt for %d of %d Brokers: %v", len(firsts), len(nodes), firsts)
	}
	var first, last time.Time
	for _, at := range firsts {
		if first.IsZero() || at.Before(first) {
			first = at
		}
		if at.After(last) {
			last = at
		}
	}
	if spread := last.Sub(first); spread <= 50*time.Millisecond {
		t.Errorf("the first attempts are spread by %s, want more than 50ms", spread)
	}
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
