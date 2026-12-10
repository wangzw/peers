//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// rrWaitTolerance covers the round trip one attempt adds to the backoff wait:
// the TCP, TLS and refusal time through the faulty relay. It is the
// project-wide three-second margin, so a gap may exceed 1.5 times
// link.reconnect_max only by that margin.
const rrWaitTolerance = 3 * time.Second

// rrReconnectMax is link.reconnect_max in this test's configuration. It is
// longer than FastReconnectMax so the first gap stays well below the cap even
// when one attempt's round trip is slow.
const rrReconnectMax = 3 * time.Second

// rrReconnectGrace is link.reconnect_grace on the dialer. The default of two
// minutes outlasts this test, and FastTimers leaves the grace at the default;
// the short value here lets the growth after the grace period happen inside the
// test. Every wait inside the grace period is link.reconnect_min (100ms) plus
// an offset, so at most two waits after the first can begin inside 200ms and
// the growth starts from link.reconnect_min well within the test.
const rrReconnectGrace = 200 * time.Millisecond

// rrMinAttempts is how many attempts the backoff assertions need. The wait
// before the first attempt is not measured, so eleven attempts give ten gaps.
// With at most two gaps inside the grace period, at least eight gaps carry the
// growth: from link.reconnect_min (100ms in FastTimers) it doubles up to
// link.reconnect_max (3s here), so the last gaps sit at the cap. Without the
// cap the intervals after it are 3.2s, 6.4s and 12.8s; an offset can keep 6.4s
// below the 1.5 times the cap plus tolerance bound of 7.5s, so the third
// interval past the cap, at least 12.8s, must be among the gaps for the check
// to fail a doubling without a cap. Fewer attempts would leave that case
// passing by the luck of a small offset.
const rrMinAttempts = 11

// TestRelayRelinkLimits checks that a dialer keeps re-establishing a relayed
// link while the relay refuses for a limit, that the peer's status detail states
// the relay's reason, and that a stated retry wait is honoured.
func TestRelayRelinkLimits(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net")}})
	if err != nil {
		t.Fatalf("issuing the faulty relay certificate: %v", err)
	}
	faulty := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
		Listen:  net.JoinHostPort(c.Addr("relay1", "net"), "39992"),
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	// The value the Broker names for the dialer's own limit is the one this
	// relay's GET /v2/me reports, so the test reads it from the same answer.
	me := c.ProbeRelay(t, "hostB", harness.RelayProbe{
		Addr:       faulty.Addr(),
		RootCAsPEM: ca.CertPEM(),
		KeyOnly:    true,
		APIKey:     relayKeyOf("b"),
		Timeout:    10 * time.Second,
	})
	if me.Answer != "ok" {
		t.Fatalf("the scripted relay answers GET /v2/me with %q, want ok", me.Answer)
	}

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	// A does not listen, so B's only candidate is A's relay address and each
	// attempt reaches the relay at once.
	rstStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers,
		"broker:\n  listen: \"\"\n"),
		harness.RelayEntriesYAML(harness.RelayEntry{Name: rstRelayName, Address: faulty.Addr(), APIKey: relayKeyOf("a"), Register: true}))
	rstStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, fmt.Sprintf("link:\n  reconnect_max: 3s\n  reconnect_grace: %s\n", rrReconnectGrace)), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rstRelayName, Address: faulty.Addr(), APIKey: relayKeyOf("b"), Register: false}))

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

	// REQ-relay-052 and REQ-broker-discovery-028, the dialer's relay user at a
	// limit: the detail names the Broker's name for the limit and the value
	// GET /v2/me reported.
	rrRefuseDials(t, faulty, harness.FaultyRefusal{
		Code:  string(relayproto.CodeUserLimit),
		Limit: string(relayproto.LimitRelayedConnections),
	})
	since := time.Now()
	c.ResetConn(t, "hostB", rstDataConn(t, c, "hostB", faulty.Addr()))
	detail := rrWaitDetail(t, opB, hostB, "hostA.peer", "refused: this relay user exceeded a limit")
	rrWaitNotConnected(t, opB, hostB, "hostA.peer")
	ownLimit := fmt.Sprintf("relayed connections (%d)", me.Limits.RelayedConnections)
	rrAssertDetailNames(t, "the dialer's own limit", detail, ownLimit)
	// The value is part of the peer's status detail in both outputs.
	rweWaitBrokerListDetail(t, hostB, "hostA.peer", ownLimit)
	rrAssertBackoff(t, faulty, idA, since)

	rrRefuseDials(t, faulty, harness.FaultyRefusal{})
	rweWaitConnected(t, hostA, "hostB.peer")
	rweWaitConnected(t, hostB, "hostA.peer")

	// REQ-broker-discovery-028, the target's relay user at a limit: the relay
	// cannot join, and the detail names neither relay user nor the limit.
	rrRefuseDials(t, faulty, harness.FaultyRefusal{
		Code:  string(relayproto.CodeTargetUnavailable),
		Cause: relayproto.CauseTargetBusy,
	})
	c.ResetConn(t, "hostB", rstDataConn(t, c, "hostB", faulty.Addr()))
	detail = rrWaitDetail(t, opB, hostB, "hostA.peer", "cannot join the connection at this time")
	rrWaitNotConnected(t, opB, hostB, "hostA.peer")
	for _, forbidden := range append([]string{"alice", "bob", "relayed_connections", "user_limits"}, rplCannotJoinLimitNames...) {
		if strings.Contains(detail, forbidden) {
			t.Fatalf("the target-side refusal %q names %q", detail, forbidden)
		}
	}

	rrRefuseDials(t, faulty, harness.FaultyRefusal{})
	rweWaitConnected(t, hostA, "hostB.peer")

	// REQ-relay-052 and REQ-broker-discovery-028, the relay at its relay-wide
	// relayed-connection limit: the detail names the relay's address and says it
	// is full, and the dialer keeps trying.
	rrRefuseDials(t, faulty, harness.FaultyRefusal{
		Code:  string(relayproto.CodeRelayFull),
		Limit: string(relayproto.LimitMaxRelayedConnections),
	})
	since = time.Now()
	c.ResetConn(t, "hostB", rstDataConn(t, c, "hostB", faulty.Addr()))
	rrWaitDetail(t, opB, hostB, "hostA.peer", "relay "+faulty.Addr()+" is full")
	rrWaitNotConnected(t, opB, hostB, "hostA.peer")
	rrAssertBackoff(t, faulty, idA, since)

	rrRefuseDials(t, faulty, harness.FaultyRefusal{})
	rweWaitConnected(t, hostA, "hostB.peer")

	// REQ-relay-053: a stated wait longer than link.reconnect_max is honoured.
	// Four seconds exceeds the three-second reconnect_max this test sets.
	const retryAfter = 4 * time.Second
	rrRefuseDials(t, faulty, harness.FaultyRefusal{
		Code:       string(relayproto.CodeUserLimit),
		Limit:      string(relayproto.LimitRelayedConnections),
		RetryAfter: retryAfter,
	})
	since = time.Now()
	c.ResetConn(t, "hostB", rstDataConn(t, c, "hostB", faulty.Addr()))
	rrAssertRetryAfter(t, faulty, idA, since, retryAfter)
	rrRefuseDials(t, faulty, harness.FaultyRefusal{})
	rweWaitConnected(t, hostA, "hostB.peer")
}

// rrRefuseDials makes the faulty relay refuse every later dial with r; an empty
// refusal removes the rule.
func rrRefuseDials(t *testing.T, faulty *harness.FaultyRelay, r harness.FaultyRefusal) {
	t.Helper()
	faulty.RefuseEndpoint(t, "dials", r)
}

// rrAssertDetailNames checks that the peer detail names each want phrase.
func rrAssertDetailNames(t *testing.T, name, detail string, want ...string) {
	t.Helper()
	for _, phrase := range want {
		if !strings.Contains(detail, phrase) {
			t.Fatalf("%s: the detail %q does not state %q", name, detail, phrase)
		}
	}
}

// rrWaitDetail waits until the session's list_brokers result and peers broker
// list both state phrase for alias and returns the list_brokers detail.
func rrWaitDetail(t *testing.T, session *harness.Session, host *harness.Node, alias, phrase string) string {
	t.Helper()
	rweWaitBrokerListDetail(t, host, alias, phrase)
	var detail string
	harness.EventuallyPoll(t, harness.EventTimeout, "list_brokers states the relay reason for "+alias, func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, session, deadline)
		if err != nil {
			return false, err.Error()
		}
		for _, broker := range out.Brokers {
			if broker.Alias != alias {
				continue
			}
			detail = broker.StatusDetail
			if broker.Reachability != "reconnecting" && broker.Reachability != "unreachable" {
				return false, "reachability is " + broker.Reachability
			}
			if !detailStartsWith(detail, phrase) {
				return false, "status_detail is " + detail
			}
			return true, ""
		}
		return false, "the peer is not listed"
	})
	return detail
}

// rrWaitNotConnected waits until list_brokers and peers broker list both show
// alias with a status other than connected.
func rrWaitNotConnected(t *testing.T, session *harness.Session, host *harness.Node, alias string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "list_brokers shows "+alias+" as not connected", func(deadline time.Time) (bool, string) {
		out, err := rsListBrokers(t, session, deadline)
		if err != nil {
			return false, err.Error()
		}
		for _, broker := range out.Brokers {
			if broker.Alias == alias {
				return broker.Status != "connected", "status is " + broker.Status
			}
		}
		return false, "the peer is not listed"
	})
	rweWaitBrokerListNotConnected(t, host, alias)
}

// rrDialTimes returns the accept times of the faulty relay's dials naming id
// after since.
func rrDialTimes(t *testing.T, faulty *harness.FaultyRelay, id string, since time.Time) []time.Time {
	t.Helper()
	var times []time.Time
	for _, leg := range faulty.Legs(t) {
		if leg.Kind == "dials" && leg.RendezvousID == id && leg.At.After(since) {
			times = append(times, leg.At)
		}
	}
	return times
}

// rrAssertBackoff checks REQ-relay-052: the attempts keep arriving, the first
// gap is below link.reconnect_max because the growth starts at
// link.reconnect_min after link.reconnect_grace, the waits reach
// link.reconnect_max, and none exceeds 1.5 times it beyond the tolerance. A
// backoff that starts at the cap fails the first check, waits that never grow
// fail the second, and a doubling without a cap fails the third.
func rrAssertBackoff(t *testing.T, faulty *harness.FaultyRelay, id string, since time.Time) {
	t.Helper()
	var times []time.Time
	harness.Eventually(t, harness.EventTimeout, "the dialer keeps reaching the relay", func() (bool, string) {
		times = rrDialTimes(t, faulty, id, since)
		return len(times) >= rrMinAttempts, fmt.Sprintf("%d dial attempts since the reset", len(times))
	})
	gaps := make([]time.Duration, 0, len(times)-1)
	for i := 1; i < len(times); i++ {
		gaps = append(gaps, times[i].Sub(times[i-1]))
	}
	if gaps[0] >= rrReconnectMax {
		t.Fatalf("the first wait is %s, already at link.reconnect_max %s; the backoff does not grow", gaps[0], rrReconnectMax)
	}
	if last := gaps[len(gaps)-1]; last < rrReconnectMax {
		t.Fatalf("the waits stop at %s, below link.reconnect_max %s", last, rrReconnectMax)
	}
	limit := rrReconnectMax*3/2 + rrWaitTolerance
	for i, gap := range gaps {
		if gap > limit {
			t.Fatalf("wait %d is %s, above 1.5 times link.reconnect_max %s plus %s", i+1, gap, rrReconnectMax, rrWaitTolerance)
		}
	}
}

// rrAssertRetryAfter checks REQ-relay-053: the next attempt after the refusal
// arrives no earlier than the stated wait.
func rrAssertRetryAfter(t *testing.T, faulty *harness.FaultyRelay, id string, since time.Time, wait time.Duration) {
	t.Helper()
	var times []time.Time
	harness.Eventually(t, harness.EventTimeout, "the dialer attempts again after the refusal", func() (bool, string) {
		times = rrDialTimes(t, faulty, id, since)
		return len(times) >= 2, fmt.Sprintf("%d dial attempts", len(times))
	})
	gap := times[1].Sub(times[0])
	if gap < wait-100*time.Millisecond {
		t.Fatalf("the next attempt arrived %s after the refusal, before the stated wait %s", gap, wait)
	}
}
