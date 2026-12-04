//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// rrWaitTolerance covers the round trip one attempt adds to the backoff wait:
// the TCP, TLS and refusal time through the faulty relay. It is the
// project-wide three-second margin, so a gap may exceed link.reconnect_max only
// by that margin.
const rrWaitTolerance = 3 * time.Second

// rrMinAttempts is how many attempts the backoff assertions need. Eight gives
// seven waits: the doubling from link.reconnect_min (100ms in FastTimers)
// settles at link.reconnect_max (400ms) after three waits, and an uncapped
// doubling passes the tolerance of three seconds by the seventh wait. Fewer
// attempts would leave a missing cap looking like a growing backoff.
const rrMinAttempts = 8

// rrReconnectMax is link.reconnect_max in this test's configuration. It is
// longer than FastReconnectMax so the first wait stays well below the cap even
// when one attempt's round trip is slow.
const rrReconnectMax = 3 * time.Second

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

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	// A does not listen, so B's only candidate is A's relay address and each
	// attempt reaches the relay at once.
	rstStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers,
		"broker:\n  listen: \"\"\n",
		harness.RelayEntriesYAML(harness.RelayEntry{Name: rstRelayName, Address: faulty.Addr(), APIKey: "a", Register: true})))
	rstStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, "link:\n  reconnect_max: 3s\n", harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rstRelayName, Address: faulty.Addr(), APIKey: "b", Register: false})))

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

	// REQ-relay-052 and REQ-broker-discovery-028, dialer's relay user at a limit.
	faulty.Refuse(t, "dial", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, 0)
	since := time.Now()
	c.ResetConn(t, "hostB", rstOneConn(t, c, "hostB", faulty.Addr()))
	rrWaitDetail(t, opB, hostB, "hostA.peer", "refused: this relay user exceeded a limit")
	rrWaitNotConnected(t, opB, hostB, "hostA.peer")
	rrAssertBackoff(t, faulty, idA, since)

	faulty.Refuse(t, "dial", relaypb.RefuseReason_REFUSE_REASON_UNSPECIFIED, 0)
	rweWaitConnected(t, hostA, "hostB.peer")
	rweWaitConnected(t, hostB, "hostA.peer")

	// REQ-broker-discovery-028, the target's relay user at a limit: the relay
	// cannot join, and the detail names neither relay user nor the limit.
	faulty.Refuse(t, "dial", relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE, 0)
	c.ResetConn(t, "hostB", rstOneConn(t, c, "hostB", faulty.Addr()))
	detail := rrWaitDetail(t, opB, hostB, "hostA.peer", "cannot join the connection at this time")
	rrWaitNotConnected(t, opB, hostB, "hostA.peer")
	for _, forbidden := range []string{"alice", "bob", "relayed_connections", "user_limits"} {
		if strings.Contains(detail, forbidden) {
			t.Fatalf("the target-side refusal %q names %q", detail, forbidden)
		}
	}

	faulty.Refuse(t, "dial", relaypb.RefuseReason_REFUSE_REASON_UNSPECIFIED, 0)
	rweWaitConnected(t, hostA, "hostB.peer")

	// REQ-relay-053: a stated wait longer than link.reconnect_max is honoured.
	// Four seconds exceeds the three-second reconnect_max this test sets.
	const retryAfter = 4 * time.Second
	faulty.Refuse(t, "dial", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, retryAfter)
	since = time.Now()
	c.ResetConn(t, "hostB", rstOneConn(t, c, "hostB", faulty.Addr()))
	rrAssertRetryAfter(t, faulty, idA, since, retryAfter)
	faulty.Refuse(t, "dial", relaypb.RefuseReason_REFUSE_REASON_UNSPECIFIED, 0)
	rweWaitConnected(t, hostA, "hostB.peer")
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
			if broker.Status == "connected" {
				return false, "the peer is still connected"
			}
			return strings.Contains(detail, phrase), "status_detail is " + detail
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
		if leg.Kind == "dial" && leg.RendezvousID == id && leg.At.After(since) {
			times = append(times, leg.At)
		}
	}
	return times
}

// rrAssertBackoff checks REQ-relay-052: the attempts keep arriving, the first
// wait is below link.reconnect_max because the backoff starts at
// link.reconnect_min, the last wait reaches link.reconnect_max, and none
// exceeds it beyond the tolerance. A constant cap fails the first check and a
// missing cap fails the third.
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
	for i, gap := range gaps {
		if gap > rrReconnectMax+rrWaitTolerance {
			t.Fatalf("wait %d is %s, above link.reconnect_max %s plus %s", i+1, gap, rrReconnectMax, rrWaitTolerance)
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
