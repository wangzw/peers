//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/harness"
)

// The release cap is ten minutes, so a one-day retry wait becomes a ten-minute
// one. The end-to-end Brokers run with the cap shortened through
// PEERS_TEST_RELAY_CLIENT_WAIT_CAP, so the same clauses are asserted with a
// wait of a few seconds.
const (
	// rwcWaitCap is the longest wait a stated retry time may impose, REQ-relay-106,
	// as the Brokers' test-build cap shortens it; rwcWaitCapEnv carries it. It is
	// well above the seconds the setup between a refusal and reading the detail
	// takes, so the detail names the refusal of its own cycle rather than a later
	// one.
	rwcWaitCap = 10 * time.Second
	// rwcWaitCapEnv is the peers_testenv variable that shortens the Broker's wait
	// cap to rwcWaitCap.
	rwcWaitCapEnv = "PEERS_TEST_RELAY_CLIENT_WAIT_CAP"
	// rwcOffset bounds the jitter added to a wait: an offset drawn from
	// [0, base/2), and the base is the cap when a relay asked for a longer wait.
	rwcOffset = rwcWaitCap / 2
	// rwcEarlyTolerance is how much before the cap the next attempt may arrive.
	rwcEarlyTolerance = time.Second
	// rwcTimeTolerance covers the difference between the relay's clock and the
	// Broker's when the two times are compared.
	rwcTimeTolerance = time.Second
	// rwcReconnectMax is the link reconnect backoff the relink case sets, so the
	// 1.5 x reconnect_max allowance stays short. It is below rwcWaitCap, so the
	// capped stated wait and not the backoff governs the next attempt.
	rwcReconnectMax = 3 * time.Second
	// rwcReconnectGrace lets the dialer re-establish a broken link inside the
	// test rather than after the default grace.
	rwcReconnectGrace = 200 * time.Millisecond
	// rwcRelayName is the entry name in each Broker's configuration.
	rwcRelayName = "r"
)

// TestRelayWaitCapped checks REQ-relay-106, with the one-day cases of
// REQ-relay-032 and REQ-relay-053: a test relay that refuses a registration or a
// relink and states a wait of one day is reached again no later than the cap
// after the refusal, while the detail states until when the Broker waits. The
// Brokers run with the cap shortened to rwcWaitCap; the two subtests run in
// parallel, each on its own cluster.
func TestRelayWaitCapped(t *testing.T) {
	t.Parallel()
	t.Run("registration", func(t *testing.T) {
		t.Parallel()
		rwcRegistrationWaitCap(t)
	})
	t.Run("relink", func(t *testing.T) {
		t.Parallel()
		rwcRelinkWaitCap(t)
	})
}

// rwcStartBroker starts a Broker with the shortened wait cap the test asserts.
func rwcStartBroker(t *testing.T, host *harness.Node, config string, relays ...string) harness.BrokerStart {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{
		ConfigYAML: config,
		RelaysYAML: strings.Join(relays, ""),
		Env:        map[string]string{rwcWaitCapEnv: rwcWaitCap.String()},
	})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	return start
}

// rwcRegistrationWaitCap covers the registration half of REQ-relay-106.
func rwcRegistrationWaitCap(t *testing.T) {
	t.Helper()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	c.TrustCA(t, "hostA", ca.CertPEM())
	faulty := rpfScriptedRelay(t, c, "relay1", "39995")
	faulty.RefuseEndpoint(t, "registrations", harness.FaultyRefusal{
		Code:       string(relayproto.CodeUserLimit),
		Limit:      string(relayproto.LimitRegistrations),
		RetryAfter: 24 * time.Hour,
	})

	hostA := c.Node("hostA")
	rwcStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rwcRelayName, Address: faulty.Addr(), APIKey: relayKeyOf("a"), Register: true},
	))
	op := rpfOperator(t, hostA)
	defer op.End(t)

	// The refusal is the first registration attempt; the next one is the second.
	detail := rwcWaitRegistrationDetail(t, op, hostA, rwcRelayName)
	first := rwcRegistrationLegs(t, faulty, 1, harness.EventTimeout)
	refusal := first[0].At

	// The stated next attempt is no later than the refusal plus the cap and the
	// offset drawn from [0, cap/2).
	nextAt := rwcTimeAfter(t, detail, "next attempt at ")
	if latest := refusal.Add(rwcWaitCap + rwcOffset + rwcTimeTolerance); nextAt.After(latest) {
		t.Fatalf("the next attempt is stated at %s, later than %s", nextAt, latest)
	}

	bound := rwcWaitCap + rwcOffset + harness.EventTimeout
	legs := rwcRegistrationLegs(t, faulty, 2, bound)
	gap := legs[1].At.Sub(refusal)
	if gap > rwcWaitCap+rwcOffset+rwcTimeTolerance {
		t.Fatalf("the next registration attempt arrived %s after the refusal, later than the cap %s plus the offset", gap, rwcWaitCap)
	}
	if gap < rwcWaitCap-rwcEarlyTolerance {
		t.Fatalf("the next registration attempt arrived %s after the refusal, before the capped wait %s", gap, rwcWaitCap)
	}
}

// rwcRelinkWaitCap covers the dial half of REQ-relay-106.
func rwcRelinkWaitCap(t *testing.T) {
	t.Helper()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	faulty := rpfScriptedRelay(t, c, "relay1", "39995")
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	// A does not listen, so B's only candidate is A's relay address.
	rwcStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers,
		"broker:\n  listen: \"\"\n"),
		harness.RelayEntriesYAML(harness.RelayEntry{Name: rwcRelayName, Address: faulty.Addr(), APIKey: relayKeyOf("a"), Register: true}))
	rwcStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers,
		fmt.Sprintf("link:\n  reconnect_max: %s\n  reconnect_grace: %s\n", rwcReconnectMax, rwcReconnectGrace)),
		harness.RelayEntriesYAML(harness.RelayEntry{Name: rwcRelayName, Address: faulty.Addr(), APIKey: relayKeyOf("b"), Register: false}))

	idA := rsRendezvousID(t, faulty.Addr(), rsIdentityFingerprint(t, hostA))
	rweWaitRegistered(t, faulty, idA)
	opA := rstOperator(t, hostA)
	defer opA.End(t)
	opB := rstOperator(t, hostB)
	defer opB.End(t)

	key := rstCreateKey(t, opA)
	r := opB.Call(t, "connect_broker", map[string]any{"address": rstRelayAddress(t, key), "key": key.Key})
	r.MustOK(t)
	rweWaitConnected(t, hostA, "hostB.peer")
	rweWaitConnected(t, hostB, "hostA.peer")

	// Refuse B's attempts to re-establish the link, stating a one-day wait, and
	// break the relayed link.
	faulty.RefuseEndpoint(t, "dials", harness.FaultyRefusal{
		Code:       string(relayproto.CodeUserLimit),
		Limit:      string(relayproto.LimitRelayedConnections),
		RetryAfter: 24 * time.Hour,
	})
	since := time.Now()
	c.ResetConn(t, "hostB", rstDataConn(t, c, "hostB", faulty.Addr()))
	rrWaitNotConnected(t, opB, hostB, "hostA.peer")

	// The first refused dial after the cut is the refusal time.
	first := rwcWaitDials(t, faulty, idA, since, 1, harness.EventTimeout)[0]

	// A's status detail in B's list_brokers result and in peers broker list
	// states until when B waits, and that time is no later than the refusal plus
	// the cap.
	at := rwcWaitPeerWait(t, opB, hostB, "hostA.peer")
	if latest := first.Add(rwcWaitCap + rwcTimeTolerance); at.After(latest) {
		t.Fatalf("the peer detail states a wait until %s, later than %s", at, latest)
	}

	// The second dial is the next attempt, which arrives no later than the cap
	// plus 1.5 x reconnect_max after the first.
	bound := rwcWaitCap + rwcReconnectMax + rwcReconnectMax/2 + harness.EventTimeout
	times := rwcWaitDials(t, faulty, idA, since, 2, bound)
	gap := times[1].Sub(first)
	if gap > rwcWaitCap+rwcReconnectMax+rwcReconnectMax/2+rwcTimeTolerance {
		t.Fatalf("the next dial arrived %s after the refusal, later than the cap plus 1.5 x reconnect_max", gap)
	}
	if gap < rwcWaitCap-rwcEarlyTolerance {
		t.Fatalf("the next dial arrived %s after the refusal, before the capped wait %s", gap, rwcWaitCap)
	}
}

// rwcWaitRegistrationDetail waits until both outputs state the relay's asked
// wait and the next attempt, requires the cap note in list_brokers, and returns
// the list_brokers detail.
func rwcWaitRegistrationDetail(t *testing.T, session *harness.Session, host *harness.Node, name string) string {
	t.Helper()
	var detail string
	harness.EventuallyPoll(t, harness.EventTimeout, "the relay detail states the capped wait and the next attempt", func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, session, deadline)
		if err != nil {
			return false, err.Error()
		}
		for _, relay := range out.Relays {
			if relay.Name == name {
				detail = relay.Detail
			}
		}
		return strings.Contains(detail, "the relay asked to wait until ") && strings.Contains(detail, "; next attempt at "), "detail is " + detail
	})
	capNote := "capped at " + rwcWaitCap.String()
	if !strings.Contains(detail, capNote) {
		t.Fatalf("the detail %q does not say the relay's asked wait is capped at %s", detail, rwcWaitCap)
	}
	relays, err := rsStatusRelays(t, host)
	if err != nil {
		t.Fatalf("%v", err)
	}
	if got := relays[name].Detail; !strings.Contains(got, "; next attempt at ") {
		t.Fatalf("peers service status detail is %q, want it to state the next attempt", got)
	}
	return detail
}

// rwcWaitPeerWait waits until list_brokers and peers broker list both state the
// time a dial through the relay waits until, and returns the time list_brokers
// states.
func rwcWaitPeerWait(t *testing.T, session *harness.Session, host *harness.Node, alias string) time.Time {
	t.Helper()
	const marker = "dials through this relay wait until "
	var detail string
	harness.EventuallyPoll(t, harness.EventTimeout, "list_brokers states until when the dial waits for "+alias, func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, session, deadline)
		if err != nil {
			return false, err.Error()
		}
		for _, broker := range out.Brokers {
			if broker.Alias != alias {
				continue
			}
			detail = broker.StatusDetail
			return strings.Contains(detail, marker), "status_detail is " + detail
		}
		return false, "the peer is not listed"
	})
	at := rwcTimeAfter(t, detail, marker)
	harness.Eventually(t, harness.EventTimeout, "peers broker list states until when the dial waits for "+alias, func() (bool, string) {
		res := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "list"}, nil)
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("peers broker list exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		header, rows, ok := sdSplitTable(res.Stdout)
		if !ok {
			return false, "the output is not a table"
		}
		detailAt := sdColumnIndex(header, "DETAIL")
		if detailAt < 0 {
			return false, fmt.Sprintf("the table has no DETAIL column: %v", header)
		}
		row := sdRowByAlias(header, rows, alias)
		if row == nil {
			return false, "no row for " + alias
		}
		return strings.Contains(row[detailAt], marker), "DETAIL is " + row[detailAt]
	})
	return at
}

// rwcTimeAfter parses the RFC 3339 time that follows marker in detail.
func rwcTimeAfter(t *testing.T, detail, marker string) time.Time {
	t.Helper()
	i := strings.Index(detail, marker)
	if i < 0 {
		t.Fatalf("the detail %q does not state %q", detail, marker)
	}
	rest := detail[i+len(marker):]
	end := strings.IndexAny(rest, ";,) (")
	if end < 0 {
		end = len(rest)
	}
	value := strings.TrimSpace(rest[:end])
	at, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatalf("the detail %q states %q after %q, not an RFC 3339 time: %v", detail, value, marker, err)
	}
	return at
}

// rwcWaitDials waits until at least count dials naming id arrived after since
// and returns their arrival times in order.
func rwcWaitDials(t *testing.T, faulty *harness.FaultyRelay, id string, since time.Time, count int, bound time.Duration) []time.Time {
	t.Helper()
	var times []time.Time
	harness.Eventually(t, bound, fmt.Sprintf("%d dial attempts naming %s", count, id), func() (bool, string) {
		times = rrDialTimes(t, faulty, id, since)
		return len(times) >= count, fmt.Sprintf("%d attempts", len(times))
	})
	return times
}

// rwcRegistrationLegs waits until the faulty relay recorded count registration
// attempts and returns them in arrival order.
func rwcRegistrationLegs(t *testing.T, faulty *harness.FaultyRelay, count int, bound time.Duration) []harness.FaultyRelayLeg {
	t.Helper()
	var legs []harness.FaultyRelayLeg
	harness.Eventually(t, bound, fmt.Sprintf("%d registration attempts at the test relay", count), func() (bool, string) {
		legs = legs[:0]
		for _, leg := range faulty.Legs(t) {
			if leg.Kind == "registrations" {
				legs = append(legs, leg)
			}
		}
		return len(legs) >= count, fmt.Sprintf("%d attempts", len(legs))
	})
	return legs
}
