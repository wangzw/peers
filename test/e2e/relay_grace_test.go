//go:build e2e

package e2e

import (
	"fmt"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	rgRelayName = "r"
	// rgRestoreDelay is the fixed moment the relay becomes reachable again: 10 s
	// after the cut, inside the default link.reconnect_grace.
	rgRestoreDelay = 10 * time.Second
)

// TestRelayGraceLastAddressFirst checks REQ-relay-014: while a relayed link's
// peer is reconnecting, the dialer tries the address the link last used (the
// relay) before the peer's direct address, and a relay restored 10 s after the
// cut brings the link back within link.dial_timeout plus three seconds.
func TestRelayGraceLastAddressFirst(t *testing.T) {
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
	rstStartBroker(t, hostA, harness.ConfigYAML(harness.RelayEntriesYAML(
		relay.Entry(rgRelayName, aKey, true, false))))
	rstStartBroker(t, hostB, harness.ConfigYAML(harness.RelayEntriesYAML(
		relay.Entry(rgRelayName, bKey, false, false))))
	rsWaitRegistered(t, relay, 1)

	opA, opB := rstOperator(t, hostA), rstOperator(t, hostB)
	defer opA.End(t)
	defer opB.End(t)

	bProxy := c.DialProxy(t, "hostB")
	key := rstCreateKey(t, opA)
	directA := rstDirectAddress(t, key)
	relayA := rstRelayAddress(t, key)
	// A's direct address is advertised but drops the dial, so attempts on it
	// time out rather than being refused.
	bProxy.AddRule(harness.DialRule{Targets: []string{directA}, Action: "hold"})

	r := opB.Call(t, "connect_broker", map[string]any{"address": relayA, "key": key.Key})
	r.MustOK(t)
	lkWaitConnected(t, hostB, "hostA.peer", harness.EventTimeout)
	lkWaitConnected(t, hostA, "hostB.peer", harness.EventTimeout)
	rpkWaitPath(t, harness.EventTimeout, opB, "hostA.peer", "relayed", relay.Address())

	dialTimeout := lgrConfigDuration(t, "B", hostB, "link.dial_timeout")
	recoveryBound := dialTimeout + lgrRecoveryMargin

	// Cut B's path to the relay: new attempts to it are held and the
	// established connection is reset. The restore removes the hold 10 s later.
	conn := rstOneConn(t, c, "hostB", relay.Address())
	cutAt := time.Now()
	rHold := bProxy.AddRule(harness.DialRule{Targets: []string{relay.Address()}, Action: "hold"})
	c.ResetConn(t, "hostB", conn)
	time.Sleep(time.Until(cutAt.Add(rgRestoreDelay)))
	bProxy.RemoveRule(rHold)

	harness.Eventually(t, recoveryBound, "B and A reconnect after the relay is reachable again", func() (bool, string) {
		b := lkStatus(t, hostB, "hostA.peer")
		a := lkStatus(t, hostA, "hostB.peer")
		return b == localpb.BrokerStatus_BROKER_STATUS_CONNECTED && a == localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
			fmt.Sprintf("B sees A as %s, A sees B as %s", b, a)
	})

	attempts := lgrAttemptsTo(lgrAttemptsSince(t, bProxy, cutAt), directA, relay.Address())
	lgrAssertLastAddressFirst(t, attempts, cutAt.Add(rgRestoreDelay), directA, relay.Address())
}

// lgrAssertLastAddressFirst checks that every round that started after restoreAt
// dialed last before direct.
func lgrAssertLastAddressFirst(t *testing.T, attempts []harness.DialConn, restoreAt time.Time, direct, last string) {
	t.Helper()
	roundStart := func(i int) bool {
		if i == 0 {
			return true
		}
		if attempts[i-1].ClosedAt.IsZero() {
			return false
		}
		return attempts[i].At.Sub(attempts[i-1].ClosedAt) > lgrRoundGap
	}
	rounds := 0
	for i, attempt := range attempts {
		if attempt.At.Before(restoreAt) || !roundStart(i) {
			continue
		}
		rounds++
		if attempt.Target != last {
			t.Fatalf("a round that started after the restore dialed %s first, want the last link's address %s (direct address %s); attempts: %s",
				attempt.Target, last, direct, lgrFormatAttempts(attempts))
		}
	}
	t.Logf("%d round starts after the restore, each dialed %s first", rounds, last)
}
