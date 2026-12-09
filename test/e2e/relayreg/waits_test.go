//go:build e2e

package relayreg

import (
	"fmt"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// rejectRelayDials refuses new dials from the named node to the relay's
// host:port on that node's dial proxy; established legs stay up. The undo is
// idempotent and also runs from the test cleanup.
func rejectRelayDials(t *testing.T, c *harness.Cluster, from string, rn *harness.RelayNode) (undo func()) {
	t.Helper()
	proxy := c.DialProxy(t, from)
	var once sync.Once
	var id string
	undo = func() {
		once.Do(func() {
			if id != "" {
				proxy.RemoveRule(id)
			}
		})
	}
	t.Cleanup(undo)
	id = proxy.AddRule(harness.DialRule{Targets: []string{rn.Address()}, Action: "refuse"})
	return undo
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

// probeJoined checks that the relay accepts a dial naming broker's rendezvous
// id. A version 2 relay answers a dial its target accepted with 200, which the
// probe reports as "ok".
func probeJoined(t *testing.T, c *harness.Cluster, rn *harness.RelayNode, broker *harness.Node, key string) {
	t.Helper()
	id, err := relayaddr.ID(rn.Address(), brokerFingerprint(t, broker))
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	res := c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: id, Timeout: harness.EventTimeout,
		TrustSelfSigned: rn.Mode() == harness.RelayModeSelfSigned,
	})
	if res.Answer != "ok" {
		t.Errorf("a dial naming %s answered %q, want ok", id, res.Answer)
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
// and the growth starts at reconnect_min again after a successful registration.
// The first attempt after losing a registration the Broker held waits only a
// random offset.
func TestREQRelay030_WaitGrowsToReconnectMax(t *testing.T) {
	t.Parallel()
	// A self-signed relay listens on the node's port itself, so the recorder
	// below can take that port over; behind the gateway the gateway keeps it.
	c := harness.Up(t, harness.TopoRelaySelfSigned(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	c.TrustCA(t, "hostA", c.CA(t).CertPEM())
	rn.AddUser(t, "alice")
	key, _ := rn.IssueKey(t, "alice")
	hostA := c.Node("hostA")
	entryYAML := harness.ConfigYAML(fastReconnect)
	entryRelays := harness.RelayEntriesYAML(rn.Entry("home", key, true))

	// Replace the relay with a recorder that accepts each registration attempt,
	// records its arrival and closes it before the TLS handshake. The Broker
	// reports a connection closed before the handshake as "relay unreachable", a
	// registration failure under the growing wait.
	rn.Stop(t, syscall.SIGTERM)
	recorder := startAttemptRecorder(t, c, rn)
	mustStartBroker(t, hostA, entryYAML, entryRelays)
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
	// first attempt after the new loss wait only the random offset.
	recorder.Stop(t)
	start := rn.Start(t)
	if !start.Running {
		t.Fatalf("the relay did not start again: exit code %d: %s", start.ExitCode, start.StderrLast)
	}
	waitRelayState(t, hostA, "home", "registered", "")
	probeJoined(t, c, rn, hostA, key)

	// The loss time is taken before the stop; the attempt times come from the
	// dial proxy, whose record exists before the loss.
	stoppedAt := time.Now()
	rn.Stop(t, syscall.SIGTERM)
	proxy := c.DialProxy(t, "hostA")
	var firstAt time.Time
	harness.Eventually(t, harness.EventTimeout, "the first attempt after the loss", func() (bool, string) {
		firstAt = time.Time{}
		for _, attempt := range proxy.Attempts() {
			if attempt.Target != rn.Address() || !attempt.At.After(stoppedAt) {
				continue
			}
			if firstAt.IsZero() || attempt.At.Before(firstAt) {
				firstAt = attempt.At
			}
		}
		return !firstAt.IsZero(), "no attempt"
	})
	// REQ-relay-030: the first attempt after losing a registration the Broker
	// held follows after only a random offset, within one second of the loss.
	if wait := firstAt.Sub(stoppedAt); wait > time.Second {
		t.Errorf("the first attempt after the reset came %s after the loss, want within 1s", wait)
	}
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
		// The version 2 connection log names the client as an address without a
		// port; a log that names a port is tolerated too.
		address := record.Source
		if host, _, err := net.SplitHostPort(record.Source); err == nil {
			address = host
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
	// The entry names the node's address, so the faulty relay must state that
	// address as its canonical one; a relay that states its wildcard listen
	// address is refused before its refusal is ever sent.
	addr := net.JoinHostPort(c.Addr("relay2", "net"), "17444")
	faulty := c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen: ":17444", Address: addr, CertPEM: leaf.CertPEM, KeyPEM: leaf.KeyPEM,
	})
	const retry = 6 * time.Second
	faulty.RefuseEndpoint(t, "registrations", harness.FaultyRefusal{
		Code:       string(relayproto.CodeUserLimit),
		Limit:      string(relayproto.LimitRegistrations),
		RetryAfter: retry,
	})
	hostA := c.Node("hostA")
	mustStartBroker(t, hostA, harness.ConfigYAML(fastReconnect), harness.RelayEntriesYAML(harness.RelayEntry{
		Name: "home", Address: addr, APIKey: unissuedKey, Register: true,
	}))

	legs := waitRegistrationLegs(t, faulty, 2)
	checkBackoff(t, "the wait after a retry_after longer than reconnect_max", legs[1].At.Sub(legs[0].At), max(retry, reconnectMax))

	faulty.RefuseEndpoint(t, "registrations", harness.FaultyRefusal{
		Code:       string(relayproto.CodeUserLimit),
		Limit:      string(relayproto.LimitRegistrations),
		RetryAfter: time.Second,
	})
	before := waitRegistrationLegs(t, faulty, len(legs)+2)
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
	setRelayEntry(t, hostA, rn.Entry("home", first, true))
	waitRelayState(t, hostA, "home", "registered", "")
	setRelayEntry(t, hostB, rn.Entry("home", second, true))

	source := rc.c.Addr("hostB", "net")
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
	leaf, err := node.SelfSignedLeaf(node.LeafOptions{Hosts: []string{c.Addr("relay2", "net"), "relay2"}})
	if err != nil {
		t.Fatalf("creating the self-signed leaf: %v", err)
	}
	faulty := c.StartFaultyRelay(t, "relay2", harness.FaultyRelaySpec{
		Listen: ":17444", CertPEM: leaf.CertPEM, KeyPEM: leaf.KeyPEM,
	})
	addr := net.JoinHostPort(c.Addr("relay2", "net"), "17444")
	mustStartBroker(t, c.Node("hostA"), harness.ConfigYAML(fastReconnect), harness.RelayEntriesYAML(harness.RelayEntry{
		Name: "home", Address: addr, APIKey: unissuedKey, Register: true,
	}))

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

// waitRegistrationLegs waits until the faulty relay accepted at least count
// registrations requests and returns them. A version 2 attempt fetches GET
// /v2/me and other endpoints too, so only its registration request counts as
// one attempt.
func waitRegistrationLegs(t *testing.T, f *harness.FaultyRelay, count int) []harness.FaultyRelayLeg {
	t.Helper()
	var legs []harness.FaultyRelayLeg
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("%d registration requests at the faulty relay", count), func() (bool, string) {
		legs = legs[:0]
		for _, leg := range f.Legs(t) {
			if leg.Kind == "registrations" {
				legs = append(legs, leg)
			}
		}
		return len(legs) >= count, fmt.Sprintf("%d registration requests", len(legs))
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
			if record.Kind == "refused" && recordSource(record.Source) == source {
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

// recordSource returns a connection log's source address without a port. The
// version 2 log names a client as a bare address; a log that names a port is
// tolerated too.
func recordSource(source string) string {
	if host, _, err := net.SplitHostPort(source); err == nil {
		return host
	}
	return source
}

// TestREQRelay030_GraceAndRestartReturn checks the rest of REQ-relay-030's
// acceptance: with link.reconnect_grace at 20 seconds, every wait inside the
// grace equals link.reconnect_min and the later waits grow to reconnect_max;
// and, with default settings, a relay restarted back after 30 seconds has both
// Brokers registered within 3 seconds and the link established within 5.
func TestREQRelay030_GraceAndRestartReturn(t *testing.T) {
	t.Parallel()
	t.Run("grace", func(t *testing.T) {
		t.Parallel()
		relay030Grace(t)
	})
	t.Run("restart", func(t *testing.T) {
		// startRelayCluster calls t.Parallel itself.
		relay030Restart(t)
	})
}

// relay030Grace records the registration attempts after a held registration is
// lost, with a 20-second grace and a short reconnect_min, so the in-grace waits
// and the later growth are both visible.
func relay030Grace(t *testing.T) {
	t.Helper()
	const (
		grace = 20 * time.Second
		min   = 500 * time.Millisecond
		max   = 3 * time.Second
		// r030Slack covers the measurement of a dial attempt's arrival.
		r030Slack = 250 * time.Millisecond
		// r030Refresh is the once-per-second status refresh, which may delay the
		// first observation of the loss.
		r030Refresh = time.Second
	)
	c := harness.Up(t, harness.TopoRelaySelfSigned(2, 1))
	rn := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	c.TrustCA(t, "hostA", c.CA(t).CertPEM())
	rn.AddUser(t, "alice")
	key, _ := rn.IssueKey(t, "alice")
	profile := fmt.Sprintf("link:\n  reconnect_min: %s\n  reconnect_max: %s\n  reconnect_grace: %s\n", min, max, grace)
	hostA := c.Node("hostA")
	mustStartBroker(t, hostA, harness.ConfigYAML(profile), harness.RelayEntriesYAML(rn.Entry("home", key, true)))
	waitRelayState(t, hostA, "home", "registered", "")

	// The loss time is taken before the stop; the attempt times come from the
	// dial proxy, whose record exists before the loss.
	stoppedAt := time.Now()
	rn.Stop(t, syscall.SIGTERM)
	proxy := c.DialProxy(t, "hostA")
	var attempts []time.Time
	harness.Eventually(t, grace+8*max+2*r030Slack+2*time.Second, "the attempts through the grace and the later growth", func() (bool, string) {
		attempts = attempts[:0]
		for _, attempt := range proxy.Attempts() {
			if attempt.Target == rn.Address() && attempt.At.After(stoppedAt) {
				attempts = append(attempts, attempt.At)
			}
		}
		if len(attempts) == 0 {
			return false, "no attempts"
		}
		last := attempts[len(attempts)-1].Sub(stoppedAt)
		return last > grace+6*max, fmt.Sprintf("%d attempts, last %s after the loss", len(attempts), last)
	})
	if first := attempts[0].Sub(stoppedAt); first > time.Second+r030Refresh {
		t.Fatalf("the first attempt came %s after the loss, want within 1s plus the status refresh", first)
	}
	boundary := stoppedAt.Add(grace)
	reachedMax := false
	for i := 1; i < len(attempts); i++ {
		gap := attempts[i].Sub(attempts[i-1])
		if attempts[i-1].Before(boundary) {
			// Inside the grace, apart from the random offset, the wait is
			// link.reconnect_min.
			if gap < min-r030Slack || gap > 3*min/2+r030Slack {
				t.Fatalf("wait %d inside the grace is %s, want link.reconnect_min %s plus its offset", i, gap, min)
			}
			continue
		}
		// After the grace the base grows from reconnect_min to reconnect_max,
		// with the offset drawn below base/2, and stays at reconnect_max.
		if gap > 3*max/2+r030Slack {
			t.Fatalf("wait %d after the grace is %s, above link.reconnect_max %s plus its offset", i, gap, max)
		}
		if gap >= max-r030Slack {
			reachedMax = true
		}
		if reachedMax && gap < max-r030Slack {
			t.Fatalf("wait %d fell to %s after a wait reached link.reconnect_max %s", i, gap, max)
		}
	}
	if !reachedMax {
		t.Fatalf("the waits after the grace never reached link.reconnect_max %s", max)
	}
}

// relay030Restart restarts a relay back after 30 seconds with the default timers,
// and checks that both Brokers register within 3 seconds and the link returns
// within 5 seconds of its return.
func relay030Restart(t *testing.T) {
	t.Helper()
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice", "bob"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
			"hostB": {{Relay: "relay1", User: "bob", Name: "home", Register: true}},
		},
	})
	rn := rc.relay(t, "relay1")
	hostA, hostB := rc.broker(t, "hostA"), rc.broker(t, "hostB")
	waitRelayState(t, hostA, "home", "registered", "")
	waitRelayState(t, hostB, "home", "registered", "")

	dialer := rc.peer(t, "hostA", "restartA")
	target := rc.peer(t, "hostB", "restartB")
	pairThroughRelay(t, rc.c, dialer, target, rn)
	targetAlias := relayedPeerAlias(t, hostB)

	rn.Stop(t, syscall.SIGTERM)
	time.Sleep(30 * time.Second)
	rn.Start(t)
	returnedAt := time.Now()
	const (
		r030RegisterBound = 3 * time.Second
		r030LinkBound     = 5 * time.Second
		// r030RestartSlack covers the once-per-second status refresh the waits
		// observe.
		r030RestartSlack = time.Second
	)
	harness.Eventually(t, r030RegisterBound+r030RestartSlack, "both Brokers register within 3s of the relay's return", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations >= 2, fmt.Sprintf("%d registrations", status.Registrations)
	})
	if took := time.Since(returnedAt); took > r030RegisterBound+r030RestartSlack {
		t.Fatalf("the Brokers registered %s after the relay's return, want within %s plus %s", took, r030RegisterBound, r030RestartSlack)
	}
	// The link's return is measured from the relay's return, not from after the
	// registration wait.
	linkDeadline := returnedAt.Add(r030LinkBound + r030RestartSlack)
	remaining := time.Until(linkDeadline)
	if remaining <= 0 {
		remaining = time.Millisecond
	}
	harness.Eventually(t, remaining, "the link returns within 5s of the relay's return", func() (bool, string) {
		return linkConnected(t, hostB, targetAlias), "the link is not connected"
	})
	if took := time.Since(returnedAt); took > r030LinkBound+r030RestartSlack {
		t.Fatalf("the link returned %s after the relay's return, want within %s plus %s", took, r030LinkBound, r030RestartSlack)
	}
}
