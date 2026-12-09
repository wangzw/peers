//go:build e2e

package e2e

import (
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// rgrReconnectGrace is link.reconnect_grace on B, which the acceptance sets
	// to ten seconds; every other link timer stays at its default.
	rgrReconnectGrace = 10 * time.Second
	// rgrReconnectMax is link.reconnect_max's default, one minute.
	rgrReconnectMax = time.Minute
	// rgrLongWait is the wait the requirement lets B reach before the cut ends.
	rgrLongWait = 30 * time.Second
	// rgrLossDetection is how long the link takes to notice the cut connection,
	// one keepalive interval.
	rgrLossDetection = 15 * time.Second
	// rgrCutObserveBound bounds the observation of a wait longer than
	// rgrLongWait. The refused dials mix the link's redials with registration
	// retries sharing one backoff, so the long gaps are split; the bound covers
	// the loss detection, the ten-second grace, the doublings to the sixth step
	// (1.5 x (2^6 - 1) seconds) and the cap (1.5 x reconnect_max), plus the
	// event timeout.
	rgrCutObserveBound = rgrLossDetection + rgrReconnectGrace + 3*(1<<6-1)*time.Second/2 + 3*rgrReconnectMax/2 + harness.EventTimeout
	// rgrReregisterBound bounds the wait for B's new registration after the cut;
	// with default timers its registration wait reaches 1.5 x reconnect_max.
	rgrReregisterBound = rgrReconnectMax + rgrReconnectMax/2 + harness.EventTimeout
	// rgrRedialBound is the requirement's two seconds from B's new registration
	// to its next dial at the relay.
	rgrRedialBound = 2 * time.Second
	// rgrLinkBound is the requirement's five seconds from the registration to
	// the link returning.
	rgrLinkBound = 5 * time.Second
	// rgrObservationSlack covers the poll that sees a request line or the link.
	rgrObservationSlack = 250 * time.Millisecond
	// rgrRelayName is the entry name in both Brokers' configurations.
	rgrRelayName = "r"
)

// TestRelayRegistrationReturnRedials checks REQ-broker-pairing-063: with B's
// link.reconnect_grace at ten seconds and every other link timer at its default,
// B is cut from the relay until its wait exceeds thirty seconds. Before the cut
// is lifted the relay's gateway drops every request whose method and path are
// exactly POST /v2/dials until it records one exactly POST /v2/registrations, so
// a dial that reaches the relay within two seconds of B's new registration is
// the kick the requirement describes. Without it the link's own backoff, at
// least thirty seconds, normally puts the next dial beyond the window, though
// that backoff timer has run since before the lift and can occasionally land
// inside it. The test asserts a dial within two seconds of the registration and
// the link back within five seconds, with no pairing call. Its
// worst case is rgrCutObserveBound plus rgrReregisterBound plus the two second
// and five second bounds, about six minutes, within the top-relay shard's
// fifteen-minute budget.
func TestRelayRegistrationReturnRedials(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay.AddUser(t, "alice")
	keyA, _ := relay.IssueKey(t, "alice")
	relay.AddUser(t, "bob")
	keyB, _ := relay.IssueKey(t, "bob")
	rsWaitKeys(t, relay, 2)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	// A does not listen, so the link is relayed and can only return through the
	// relay. B sets only link.reconnect_grace; its other link timers are the
	// defaults.
	configA := harness.ConfigYAML("broker:\n  listen: \"\"\n")
	relaysA := harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rgrRelayName, Address: relay.Address(), APIKey: keyA, Register: true})
	rpfStartBroker(t, hostA, configA, relaysA)
	rpfStartBroker(t, hostB, harness.ConfigYAML(
		"link:\n  reconnect_grace: "+rgrReconnectGrace.String()+"\n"),
		harness.RelayEntriesYAML(harness.RelayEntry{Name: rgrRelayName, Address: relay.Address(), APIKey: keyB, Register: true}))
	rsWaitRegistered(t, relay, 2)
	c.BlockPair(t, "hostA", "hostB")

	opA := rpfOperator(t, hostA)
	defer opA.End(t)
	opB := rpfOperator(t, hostB)
	defer opB.End(t)

	key := rpfCreateKey(t, opA)
	address := rpfAddressAt(t, key, relay.Address())
	r := opB.Call(t, "connect_broker", map[string]any{"address": address, "key": key.Key})
	r.MustOK(t)
	rweWaitConnected(t, hostA, "hostB.peer")
	rweWaitConnected(t, hostB, "hostA.peer")
	rpkWaitPath(t, harness.EventTimeout, opB, "hostA.peer", "relayed", relay.Address())

	// Cut B from the relay through the dial proxy, and end the cut once two
	// successive refused dial attempts are at least thirty seconds apart, which
	// shows B's wait has passed thirty seconds.
	cut := time.Now()
	undo := c.Block(t, "hostB", relay.Address())
	harness.Eventually(t, rgrCutObserveBound, "B's wait between refused dials passes thirty seconds", func() (bool, string) {
		gap, ok := rgrLastAttemptGap(t, c, relay.Address(), cut)
		if !ok {
			return false, "fewer than two refused dial attempts"
		}
		return gap >= rgrLongWait, "the last two attempts are " + gap.String() + " apart"
	})

	// Before lifting the cut, make the relay's gateway drop every request whose
	// method and path are exactly POST /v2/dials until it records one exactly
	// POST /v2/registrations. A dial before that registration is then closed
	// without an answer, so a dial that reaches the relay within two seconds of
	// the registration is the kick REQ-broker-pairing-063 requires; without it
	// the link's own backoff, at least thirty seconds, normally puts the next
	// dial beyond the window, though that timer has run since before the lift and
	// can occasionally land inside it.
	relay.Gateway().DropUntil(t, "POST", relayproto.PathDials, "POST", relayproto.PathRegistrations)
	t.Cleanup(func() { relay.Gateway().ClearDrop(t) })
	snapshot, err := relay.Gateway().RequestLinesOK()
	if err != nil {
		t.Fatalf("reading the relay gateway's request lines: %v", err)
	}
	first := len(snapshot)
	undo()

	// B registers again.
	registrationLine := -1
	var registeredAt time.Time
	harness.Eventually(t, rgrReregisterBound, "B registers again", func() (bool, string) {
		lines, err := relay.Gateway().RequestLinesOK()
		if err != nil {
			return false, err.Error()
		}
		for i := first; i < len(lines); i++ {
			if strings.HasPrefix(lines[i], "POST "+relayproto.PathRegistrations+" ") {
				registrationLine, registeredAt = i, time.Now()
				return true, ""
			}
		}
		return false, "no new registration has reached the relay since the cut was lifted"
	})

	// Within two seconds of it a dial reaches the relay, and the link returns
	// within five seconds.
	harness.Eventually(t, rgrRedialBound+rgrObservationSlack, "a dial reaches the relay within two seconds of B's registration", func() (bool, string) {
		lines, err := relay.Gateway().RequestLinesOK()
		if err != nil {
			return false, err.Error()
		}
		for i := registrationLine + 1; i < len(lines); i++ {
			if strings.HasPrefix(lines[i], "POST "+relayproto.PathDials+" ") {
				return true, ""
			}
		}
		return false, "no dial has reached the relay since the registration"
	})
	if took := time.Since(registeredAt); took > rgrRedialBound+rgrObservationSlack {
		t.Fatalf("B redialed %s after its registration, want within %s", took, rgrRedialBound)
	}
	remaining := rgrLinkBound + rgrObservationSlack - time.Since(registeredAt)
	if remaining < 0 {
		remaining = 0
	}
	rgrWaitPeerConnected(t, opB, "hostA.peer", remaining)
	if took := time.Since(registeredAt); took > rgrLinkBound+rgrObservationSlack {
		t.Fatalf("the link returned %s after B's registration, want within %s", took, rgrLinkBound)
	}
}

// rgrLastAttemptGap returns the gap between the last two refused dial-proxy
// attempts to target after since.
func rgrLastAttemptGap(t *testing.T, c *harness.Cluster, target string, since time.Time) (time.Duration, bool) {
	t.Helper()
	var times []time.Time
	for _, conn := range c.DialProxy(t, "hostB").Attempts() {
		if conn.Target == target && conn.At.After(since) {
			times = append(times, conn.At)
		}
	}
	if len(times) < 2 {
		return 0, false
	}
	sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
	return times[len(times)-1].Sub(times[len(times)-2]), true
}

// rgrWaitPeerConnected waits within bound until list_brokers shows the peer's
// link established.
func rgrWaitPeerConnected(t *testing.T, session *harness.Session, alias string, bound time.Duration) {
	t.Helper()
	harness.Eventually(t, bound, "the link with "+alias+" returns", func() (bool, string) {
		r := session.Call(t, "list_brokers", nil) // eventually-call-allow: the link state is read from a live Broker inside this wait
		r.MustOK(t)
		out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
		if err != nil {
			return false, err.Error()
		}
		for _, broker := range out.Brokers {
			if broker.Alias == alias {
				return broker.LinkState == "established", "link state is " + broker.LinkState
			}
		}
		return false, "the peer is not listed"
	})
}
