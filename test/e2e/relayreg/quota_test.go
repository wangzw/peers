//go:build e2e

package relayreg

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// quotaClockTarget is the fixed UTC time the quota tests start the relay's
// injected clock at: a Monday in the middle of a month, far from midnight, so
// day, week and month boundaries are deterministic.
var quotaClockTarget = time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC)

// TestREQRelay099_QuotaAcceptance checks the acceptance of REQ-relay-099: a
// relay user's daily 10 MiB quota lets one more message through, closes its
// relayed connections with 4003 quota_exhausted, refuses its dials stating the
// next 00:00 UTC, refuses dials to its registrations as a busy target, leaves
// other relay users' links up, and starts from zero after the period boundary
// advanced through the peers_testenv clock injection.
func TestREQRelay099_QuotaAcceptance(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 3,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"u", "v", "w"}},
		RelayConfig: map[string]string{"relay1": `limits:
  quota: 10485760
  quota_period: day
  bandwidth: 67108864
  link_connection_bandwidth: 67108864
`},
		BrokerConfig: map[string]string{
			"hostA": fastReconnect,
			"hostB": fastReconnect,
			"hostC": fastReconnect,
		},
		BrokerEnv: map[string]string{"PEERS_TEST_INBOUND_LIMIT_INTERVAL": "1ms"},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "u", Name: "home", Register: true}},
			"hostB": {{Relay: "relay1", User: "v", Name: "home", Register: true}},
			"hostC": {{Relay: "relay1", User: "w", Name: "home", Register: true}},
		},
		RelayClockOffset: true,
		RelayClockStart:  map[string]time.Time{"relay1": quotaClockTarget},
	})
	rn := rc.relay(t, "relay1")
	for _, node := range []string{"hostA", "hostB", "hostC"} {
		waitRelayState(t, rc.broker(t, node), "home", "registered", "")
	}

	uPeer := rc.peer(t, "hostA", "quota099u")
	vPeer := rc.peer(t, "hostB", "quota099v")
	wPeer := rc.peer(t, "hostC", "quota099w")

	// V's link with W exists before U uses its quota and must stay up.
	pairThroughRelay(t, rc.c, vPeer, wPeer, rn)
	vwAlias := relayedPeerAlias(t, vPeer.node)

	pairThroughRelay(t, rc.c, uPeer, vPeer, rn)
	uvAlias := relayedPeerAlias(t, uPeer.node)
	waitAgentVisible(t, uPeer.sess, "quota099v")

	// U's Broker sends more than 10 MiB of messages over the relayed link. The
	// relay closes the link when the forwarded payload reaches the quota.
	chunk := strings.Repeat("q", 980_000)
	for i := 0; i < 12; i++ {
		result := uPeer.sess.Call(t, "send_message", map[string]any{
			"to":      "quota099v@" + uvAlias,
			"message": chunk,
		})
		if result.IsError {
			break
		}
	}
	waitLinkNotConnected(t, uPeer.node, uvAlias)

	var status harness.RelayStatus
	var resetsAt time.Time
	harness.Eventually(t, harness.EventTimeout, "the status record to show U's quota used up", func() (bool, string) {
		var ok bool
		status, ok = rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		for _, record := range status.Usage {
			if record.User == "u" {
				if record.Quota != 10485760 || record.QuotaUsed < 10485760 || record.QuotaResetsAt.IsZero() {
					return false, fmt.Sprintf("u quota %d used %d resets %v", record.Quota, record.QuotaUsed, record.QuotaResetsAt)
				}
				resetsAt = record.QuotaResetsAt
				return true, ""
			}
		}
		return false, "no usage record for u"
	})
	wantResets := time.Date(2026, 6, 16, 0, 0, 0, 0, time.UTC)
	if !resetsAt.Equal(wantResets) {
		t.Errorf("U's quota_resets_at = %v, want the next day's start %v", resetsAt, wantResets)
	}

	// A new pairing from U's Broker is refused stating the quota and when the
	// period ends.
	text := connectThroughRelay(t, rc.c, uPeer, vPeer, rn)
	for _, want := range []string{
		"relay refused: this relay user's traffic quota is used up",
		resetsAt.UTC().Format(time.RFC3339),
	} {
		if !strings.Contains(text, want) {
			t.Errorf("U's pairing failure %q does not state %q", text, want)
		}
	}

	// A pairing from V's Broker to U's Broker is refused as a busy target
	// without naming the target user or its limit.
	text = connectThroughRelay(t, rc.c, vPeer, uPeer, rn)
	if !strings.Contains(text, "relay cannot join the connection at this time") {
		t.Errorf("V to U pairing failure = %q, want the target-busy text", text)
	}
	for _, absent := range []string{"quota", "traffic", "relay user u", "used up"} {
		if strings.Contains(text, absent) {
			t.Errorf("V to U pairing failure %q names %q", text, absent)
		}
	}

	// The same two refusals through peers broker connect.
	uPairAddr, uPairKey := relayPairingKeyThroughRelay(t, rc.c, uPeer, vPeer, rn)
	uCLI := uPeer.node.Exec(t, []string{"/usr/local/bin/peers", "broker", "connect", uPairAddr, "--key", uPairKey}, nil)
	uText := uCLI.Stdout + uCLI.Stderr
	if uCLI.ExitCode == 0 {
		t.Errorf("peers broker connect from U succeeded: %s", uText)
	}
	for _, want := range []string{
		"relay_failed",
		"relay refused: this relay user's traffic quota is used up",
		resetsAt.UTC().Format(time.RFC3339),
	} {
		if !strings.Contains(uText, want) {
			t.Errorf("peers broker connect from U printed %q, want it to state %q", uText, want)
		}
	}
	for _, absent := range []string{"target_unavailable", "target_busy", "relayed_connections", "pending_dials", "target_share", "relay user v"} {
		if strings.Contains(uText, absent) {
			t.Errorf("peers broker connect from U leaked the target's limit %q: %s", absent, uText)
		}
	}

	vPairAddr, vPairKey := relayPairingKeyThroughRelay(t, rc.c, vPeer, uPeer, rn)
	vCLI := vPeer.node.Exec(t, []string{"/usr/local/bin/peers", "broker", "connect", vPairAddr, "--key", vPairKey}, nil)
	vText := vCLI.Stdout + vCLI.Stderr
	if vCLI.ExitCode == 0 {
		t.Errorf("peers broker connect from V to U succeeded: %s", vText)
	}
	for _, want := range []string{"relay_failed", "relay cannot join the connection at this time"} {
		if !strings.Contains(vText, want) {
			t.Errorf("peers broker connect from V to U printed %q, want it to state %q", vText, want)
		}
	}
	for _, absent := range []string{
		"quota", "quota_exhausted", "traffic", "relay user u", "used up",
		"relayed_connections", "registrations", "pending_dials", "target_share",
		"target_unavailable", "target_busy",
	} {
		if strings.Contains(vText, absent) {
			t.Errorf("peers broker connect from V to U leaked %q: %s", absent, vText)
		}
	}

	// V's link with W stays connected throughout.
	if !linkConnected(t, vPeer.node, vwAlias) {
		t.Errorf("V's link with W closed after U's quota was used up")
	}

	// Move the relay's clock past 00:00 UTC: U's count starts from zero and
	// U's Broker pairs again. The Broker is restarted so its own dial wait,
	// which is capped at ten minutes, does not outlast the moved relay clock.
	rc.setRelayClockAt(t, "relay1", quotaClockTarget.Add(24*time.Hour))
	wantNextResets := time.Date(2026, 6, 17, 0, 0, 0, 0, time.UTC)
	harness.Eventually(t, harness.EventTimeout, "U's quota reset after the period boundary", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		for _, record := range status.Usage {
			if record.User == "u" {
				if !record.QuotaResetsAt.Equal(wantNextResets) || record.QuotaUsed >= 10485760 {
					return false, fmt.Sprintf("resets %v used %d, want %v and below the quota", record.QuotaResetsAt, record.QuotaUsed, wantNextResets)
				}
				return true, ""
			}
		}
		return false, "no usage record for u"
	})
	hostA := rc.broker(t, "hostA")
	hostA.StopBroker(t, syscall.SIGTERM)
	mustStartBroker(t, hostA, string(hostA.ReadConfig(t)), string(hostA.ReadRelays(t)))
	waitRelayState(t, hostA, "home", "registered", "")
	uAgain := rc.peer(t, "hostA", "quota099u2")
	if text := connectThroughRelay(t, rc.c, uAgain, vPeer, rn); text != "" {
		t.Errorf("U's pairing after the period boundary failed: %s", text)
	}
}

// TestREQRelay099_ZeroQuotaNotLimited checks that limits.quota 0 puts no limit
// on a relay user's traffic.
func TestREQRelay099_ZeroQuotaNotLimited(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"u"}},
		RelayConfig: map[string]string{"relay1": `limits:
  quota: 0
  quota_period: day
`},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "u")
	leg, accept := quotaScriptedPair(t, rc, rn, "hostA", "quota099zero", key)
	total := int64(2 << 20)
	if written := rc.c.RelayClientSend(t, "hostA", leg, total, 32<<10); written != total {
		t.Fatalf("the scripted dialer wrote %d bytes of %d", written, total)
	}
	harness.Eventually(t, harness.EventTimeout, "the target to read 2 MiB with no quota", func() (bool, string) {
		got := rc.c.RelayClientStats(t, "hostA", accept).BytesRead
		return got >= total, fmt.Sprintf("the target read %d of %d bytes", got, total)
	})
	if events := rc.c.RelayClientEvents(t, "hostA", leg); events.Closed {
		t.Errorf("a connection with no quota closed: %d %q", events.CloseCode, events.CloseReason)
	}
	rc.c.RelayClientClose(t, "hostA", accept)
	rc.c.RelayClientClose(t, "hostA", leg)
}

// quotaScriptedPair registers a scripted target under name with targetKey, dials
// it with dialerKey and returns the dial leg and the accept leg.
func quotaScriptedPair(t *testing.T, rc *relayCluster, rn *harness.RelayNode, node, name, dialerKey string) (dialLeg, acceptLeg string) {
	t.Helper()
	id, reg := openDataplaneTarget(t, rc.c, node, rn, name, dialerKey, true)
	t.Cleanup(func() { rc.c.RelayClientClose(t, node, reg.Leg) })
	dial := openDataplaneDial(t, rc.c, node, rn, dialerKey, id, false)
	if dial.Answer.Kind != "joined" {
		t.Fatalf("the dial answered %q (%s), want joined", dial.Answer.Kind, dial.Answer.Reason)
	}
	accept := waitDialAccept(t, rc.c, node, reg.Leg)
	return dial.Leg, accept
}

// TestREQRelay054_QuotaOverride checks the per-user quota override in both
// directions: a user with a quota under a global quota of 0 is held to it while
// another user is not, and a user with an explicit quota of 0 under a global
// quota is not limited while another user is.
func TestREQRelay054_QuotaOverride(t *testing.T) {
	const (
		quota = int64(10 << 20)
		total = int64(11 << 20)
		frame = 32 << 10
	)
	t.Run("quota only for U", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"u", "v"}},
			RelayConfig: map[string]string{"relay1": `limits:
  quota: 0
  bandwidth: 67108864
  link_connection_bandwidth: 67108864
user_limits:
  u:
    quota: 10485760
    quota_period: day
`},
			RelayClockOffset: true,
			RelayClockStart:  map[string]time.Time{"relay1": quotaClockTarget},
		})
		rn := rc.relay(t, "relay1")
		uKey := rc.key(t, "relay1", "u")
		uLeg, uAccept := quotaScriptedPair(t, rc, rn, "hostA", "u", uKey)
		rc.c.RelayClientSend(t, "hostA", uLeg, quota, frame)
		harness.Eventually(t, harness.EventTimeout, "U's over-quota connection to close", func() (bool, string) {
			events := rc.c.RelayClientEvents(t, "hostA", uLeg)
			if !events.Closed {
				return false, "the leg is still open"
			}
			return events.CloseCode == 4003 && events.CloseReason == "quota_exhausted",
				fmt.Sprintf("closed with %d %q", events.CloseCode, events.CloseReason)
		})
		harness.Eventually(t, harness.EventTimeout, "U's quota usage to reach the limit", func() (bool, string) {
			status, ok := rn.Status(t)
			if !ok {
				return false, "no status record"
			}
			wantResets := time.Date(2026, 6, 16, 0, 0, 0, 0, time.UTC)
			for _, record := range status.Usage {
				switch record.User {
				case "u":
					if record.Quota != quota || record.QuotaUsed < quota || !record.QuotaResetsAt.Equal(wantResets) {
						return false, fmt.Sprintf("u quota %d used %d resets %v, want %v", record.Quota, record.QuotaUsed, record.QuotaResetsAt, wantResets)
					}
				case "v":
					if record.Quota != 0 || record.QuotaUsed != 0 || !record.QuotaResetsAt.IsZero() {
						return false, fmt.Sprintf("v quota %d used %d resets %v, want none", record.Quota, record.QuotaUsed, record.QuotaResetsAt)
					}
				}
			}
			if len(status.Usage) < 2 {
				return false, "usage records are not both listed"
			}
			return true, ""
		})
		rc.c.RelayClientClose(t, "hostA", uAccept)

		vKey := rc.key(t, "relay1", "v")
		vLeg, vAccept := quotaScriptedPair(t, rc, rn, "hostA", "v", vKey)
		rc.c.RelayClientSend(t, "hostA", vLeg, total, frame)
		waitReadBytes(t, rc.c, "hostA", vAccept, total)
		if events := rc.c.RelayClientEvents(t, "hostA", vLeg); events.Closed {
			t.Errorf("V, without a quota, closed with %d %q", events.CloseCode, events.CloseReason)
		}
		rc.c.RelayClientClose(t, "hostA", vAccept)
		rc.c.RelayClientClose(t, "hostA", vLeg)
	})

	t.Run("quota zero override for U", func(t *testing.T) {
		rc := startRelayCluster(t, relayClusterSpec{
			Brokers: 2,
			Relays:  1,
			Users:   map[string][]string{"relay1": {"u", "v"}},
			RelayConfig: map[string]string{"relay1": `limits:
  quota: 10485760
  quota_period: month
  bandwidth: 67108864
  link_connection_bandwidth: 67108864
user_limits:
  u:
    quota: 0
`},
			RelayClockOffset: true,
			RelayClockStart:  map[string]time.Time{"relay1": quotaClockTarget},
		})
		rn := rc.relay(t, "relay1")
		uKey := rc.key(t, "relay1", "u")
		uLeg, uAccept := quotaScriptedPair(t, rc, rn, "hostA", "u", uKey)
		rc.c.RelayClientSend(t, "hostA", uLeg, total, frame)
		waitReadBytes(t, rc.c, "hostA", uAccept, total)
		if events := rc.c.RelayClientEvents(t, "hostA", uLeg); events.Closed {
			t.Errorf("U, with an explicit zero quota override, closed with %d %q", events.CloseCode, events.CloseReason)
		}
		rc.c.RelayClientClose(t, "hostA", uAccept)
		rc.c.RelayClientClose(t, "hostA", uLeg)

		vKey := rc.key(t, "relay1", "v")
		vLeg, vAccept := quotaScriptedPair(t, rc, rn, "hostA", "v", vKey)
		rc.c.RelayClientSend(t, "hostA", vLeg, quota, frame)
		harness.Eventually(t, harness.EventTimeout, "V's over-quota connection to close", func() (bool, string) {
			events := rc.c.RelayClientEvents(t, "hostA", vLeg)
			if !events.Closed {
				return false, "the leg is still open"
			}
			return events.CloseCode == 4003 && events.CloseReason == "quota_exhausted",
				fmt.Sprintf("closed with %d %q", events.CloseCode, events.CloseReason)
		})
		harness.Eventually(t, harness.EventTimeout, "V's quota usage and U's explicit zero override", func() (bool, string) {
			status, ok := rn.Status(t)
			if !ok {
				return false, "no status record"
			}
			wantResets := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
			var sawU, sawV bool
			for _, record := range status.Usage {
				switch record.User {
				case "u":
					sawU = true
					if record.Quota != 0 || record.QuotaUsed != 0 || !record.QuotaResetsAt.IsZero() {
						return false, fmt.Sprintf("u quota %d used %d resets %v, want none", record.Quota, record.QuotaUsed, record.QuotaResetsAt)
					}
				case "v":
					sawV = true
					if record.Quota != quota || record.QuotaUsed < quota || !record.QuotaResetsAt.Equal(wantResets) {
						return false, fmt.Sprintf("v quota %d used %d resets %v, want %d and %v",
							record.Quota, record.QuotaUsed, record.QuotaResetsAt, quota, wantResets)
					}
				}
			}
			return sawU && sawV, "usage records are not both listed"
		})
		rc.c.RelayClientClose(t, "hostA", vAccept)
	})
}

// waitReadBytes waits until the leg read at least want bytes.
func waitReadBytes(t *testing.T, c *harness.Cluster, node, leg string, want int64) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("the leg to read %d bytes", want), func() (bool, string) {
		got := c.RelayClientStats(t, node, leg).BytesRead
		return got >= want, fmt.Sprintf("the leg read %d of %d bytes", got, want)
	})
}

// TestREQRelay054_QuotaPeriodOverride checks per-user quota periods and the
// explicit zero override in one cluster: a day-period user rolls at its day
// boundary while week- and month-period users keep their counts, the month and
// week reset times are their own UTC boundaries, and a user with an explicit
// quota of 0 has no quota despite the global quota and a period override.
func TestREQRelay054_QuotaPeriodOverride(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"u", "v", "w", "z"}},
		RelayConfig: map[string]string{"relay1": `limits:
  quota: 10485760
  quota_period: month
  bandwidth: 67108864
  link_connection_bandwidth: 67108864
user_limits:
  u:
    quota_period: day
  v:
    quota_period: week
  z:
    quota: 0
    quota_period: day
`},
		RelayClockOffset: true,
		RelayClockStart:  map[string]time.Time{"relay1": quotaClockTarget},
	})
	rn := rc.relay(t, "relay1")
	payload := bytes.Repeat([]byte("p"), 4096)
	for _, user := range []string{"u", "v", "w", "z"} {
		key := rc.key(t, "relay1", user)
		leg, accept := quotaScriptedPair(t, rc, rn, "hostA", "period"+user, key)
		rc.c.RelayClientWrite(t, "hostA", leg, payload)
		waitRead(t, rc.c, "hostA", accept, payload)
		rc.c.RelayClientClose(t, "hostA", accept)
		rc.c.RelayClientClose(t, "hostA", leg)
	}

	type quotaWant struct {
		quota, used int64
		resets      time.Time
	}
	waitUsage := func(phase string, want map[string]quotaWant) {
		t.Helper()
		harness.Eventually(t, harness.EventTimeout, phase, func() (bool, string) {
			status, ok := rn.Status(t)
			if !ok {
				return false, "no status record"
			}
			seen := map[string]quotaWant{}
			for _, record := range status.Usage {
				seen[record.User] = quotaWant{quota: record.Quota, used: record.QuotaUsed, resets: record.QuotaResetsAt}
			}
			for user, expected := range want {
				got, ok := seen[user]
				if !ok {
					return false, "no usage record for " + user
				}
				if got.quota != expected.quota || got.used != expected.used || !got.resets.Equal(expected.resets) {
					return false, fmt.Sprintf("%s quota %d used %d resets %v, want %d %d %v",
						user, got.quota, got.used, got.resets, expected.quota, expected.used, expected.resets)
				}
			}
			return true, ""
		})
	}
	const quota = int64(10485760)
	dayResets := time.Date(2026, 6, 16, 0, 0, 0, 0, time.UTC)
	weekResets := time.Date(2026, 6, 22, 0, 0, 0, 0, time.UTC)
	monthResets := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	waitUsage("all four users' initial quota periods", map[string]quotaWant{
		"u": {quota, 4096, dayResets},
		"v": {quota, 4096, weekResets},
		"w": {quota, 4096, monthResets},
		"z": {0, 0, time.Time{}},
	})

	rc.setRelayClockAt(t, "relay1", quotaClockTarget.Add(24*time.Hour))
	waitUsage("only the day-period user rolling at the next day", map[string]quotaWant{
		"u": {quota, 0, dayResets.Add(24 * time.Hour)},
		"v": {quota, 4096, weekResets},
		"w": {quota, 4096, monthResets},
		"z": {0, 0, time.Time{}},
	})
}

// relayPairingKeyThroughRelay creates a pairing key for target through rn
// with the direct path between dialer and target blocked and returns its relay
// address and key.
func relayPairingKeyThroughRelay(t *testing.T, c *harness.Cluster, dialer, target *relayPeer, rn *harness.RelayNode) (address, key string) {
	t.Helper()
	undo := c.BlockPair(t, dialer.name, target.name)
	t.Cleanup(undo)
	pairing := target.sess.Call(t, "create_pairing_key", map[string]any{})
	pairing.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(pairing.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return relayAddressIn(t, out.Addresses, rn.Address()), out.Key
}

// checkQuotaCell parses the text table in output and asserts the QUOTA cell
// of user's row equals want exactly, rather than matching a substring
// elsewhere on the row such as a dash in NOTE.
func checkQuotaCell(t *testing.T, output, user, want string) {
	t.Helper()
	type column struct {
		name  string
		start int
	}
	columnsOf := func(line string) []column {
		var cols []column
		for i := 0; i < len(line); {
			for i < len(line) && line[i] == ' ' {
				i++
			}
			if i >= len(line) {
				break
			}
			start := i
			for i < len(line) && line[i] != ' ' {
				i++
			}
			cols = append(cols, column{name: line[start:i], start: start})
		}
		return cols
	}
	lines := strings.Split(output, "\n")
	var cols []column
	quotaIdx := -1
	for _, line := range lines {
		cols = columnsOf(line)
		quotaIdx = -1
		for i, col := range cols {
			if col.name == "QUOTA" {
				quotaIdx = i
				break
			}
		}
		if quotaIdx >= 0 {
			break
		}
	}
	if quotaIdx < 0 || len(cols) == 0 {
		t.Fatalf("the output has no QUOTA table header:\n%s", output)
	}
	for _, line := range lines {
		rowCols := columnsOf(line)
		if len(rowCols) == 0 {
			continue
		}
		userEnd := len(line)
		if len(rowCols) > 1 {
			userEnd = rowCols[1].start
		}
		if strings.TrimSpace(line[rowCols[0].start:userEnd]) != user {
			continue
		}
		start := cols[quotaIdx].start
		if start > len(line) {
			t.Fatalf("the row for %s is shorter than its QUOTA column: %q", user, line)
		}
		end := len(line)
		if quotaIdx+1 < len(cols) && cols[quotaIdx+1].start <= len(line) {
			end = cols[quotaIdx+1].start
		}
		if got := strings.TrimSpace(line[start:end]); got != want {
			t.Errorf("QUOTA cell for %s = %q, want %q in row %q", user, got, want, line)
		}
		return
	}
	t.Fatalf("the output has no row for %s:\n%s", user, output)
}

// TestREQRelay054_QuotaDisplay checks that peers-relay user list and status
// show the QUOTA column and their JSON documents carry the quota fields while
// the relay runs, and that the saved usage after it stops shows no quota.
func TestREQRelay054_QuotaDisplay(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"u", "v"}},
		RelayConfig: map[string]string{"relay1": `limits:
  quota: 10485760
  quota_period: day
user_limits:
  v:
    quota: 0
`},
	})
	rn := rc.relay(t, "relay1")
	uKey := rc.key(t, "relay1", "u")
	leg, accept := quotaScriptedPair(t, rc, rn, "hostA", "quotaDisplay", uKey)
	payload := bytes.Repeat([]byte("d"), 4096)
	rc.c.RelayClientWrite(t, "hostA", leg, payload)
	waitRead(t, rc.c, "hostA", accept, payload)

	var uResets time.Time
	harness.Eventually(t, harness.EventTimeout, "the status record to show U's quota usage", func() (bool, string) {
		status, ok := rn.Status(t)
		if !ok {
			return false, "no status record"
		}
		var sawU, sawV bool
		for _, record := range status.Usage {
			switch record.User {
			case "u":
				sawU = true
				if record.Quota != 10485760 || record.QuotaUsed != 4096 || record.QuotaResetsAt.IsZero() {
					return false, fmt.Sprintf("u quota %d used %d resets %v", record.Quota, record.QuotaUsed, record.QuotaResetsAt)
				}
				uResets = record.QuotaResetsAt
			case "v":
				sawV = true
				if record.Quota != 0 || record.QuotaUsed != 0 || !record.QuotaResetsAt.IsZero() {
					return false, fmt.Sprintf("v quota %d used %d resets %v, want none", record.Quota, record.QuotaUsed, record.QuotaResetsAt)
				}
			}
		}
		return sawU && sawV, "the usage records are not both listed"
	})

	checkTextRow := func(t *testing.T, output, user, wantQuota string) {
		t.Helper()
		checkQuotaCell(t, output, user, wantQuota)
	}

	list := rn.Command(t, "user", "list")
	if list.ExitCode != 0 {
		t.Fatalf("peers-relay user list: exit code %d: %s%s", list.ExitCode, list.Stdout, list.Stderr)
	}
	checkTextRow(t, list.Stdout, "u", "4 KiB / 10 MiB")
	checkTextRow(t, list.Stdout, "v", "-")

	type userListEntry struct {
		Name          string  `json:"name"`
		Quota         *int64  `json:"quota"`
		QuotaUsed     *int64  `json:"quota_used"`
		QuotaResetsAt *string `json:"quota_resets_at"`
	}
	var listDoc struct {
		Users []userListEntry `json:"users"`
	}
	listJSON := rn.Command(t, "user", "list", "--json")
	if listJSON.ExitCode != 0 {
		t.Fatalf("peers-relay user list --json: exit code %d: %s%s", listJSON.ExitCode, listJSON.Stdout, listJSON.Stderr)
	}
	if err := json.Unmarshal([]byte(listJSON.Stdout), &listDoc); err != nil {
		t.Fatalf("decode user list --json %q: %v", listJSON.Stdout, err)
	}
	for _, entry := range listDoc.Users {
		switch entry.Name {
		case "u":
			if entry.Quota == nil || *entry.Quota != 10485760 || entry.QuotaUsed == nil || *entry.QuotaUsed != 4096 ||
				entry.QuotaResetsAt == nil || *entry.QuotaResetsAt != uResets.UTC().Format(time.RFC3339) {
				t.Errorf("user list --json u = %+v, want quota 10485760 used 4096 resets %s", entry, uResets.UTC().Format(time.RFC3339))
			}
		case "v":
			if entry.Quota != nil || entry.QuotaUsed != nil || entry.QuotaResetsAt != nil {
				t.Errorf("user list --json v = %+v, want no quota members", entry)
			}
		}
	}

	// The running relay's status record file carries the quota members only
	// for the user with a quota.
	statusRecord := rc.c.Node(rn.Node()).ReadFile(t, rn.Paths().StatusFile)
	var statusDoc struct {
		Usage []map[string]json.RawMessage `json:"usage"`
	}
	if err := json.Unmarshal(statusRecord, &statusDoc); err != nil {
		t.Fatalf("decode status record %q: %v", statusRecord, err)
	}
	for _, record := range statusDoc.Usage {
		var user string
		if raw, ok := record["user"]; ok {
			_ = json.Unmarshal(raw, &user)
		}
		switch user {
		case "u":
			for key, want := range map[string]int64{"quota": 10485760, "quota_used": 4096} {
				raw, ok := record[key]
				if !ok {
					t.Errorf("status record u has no %q member", key)
					continue
				}
				var got int64
				if err := json.Unmarshal(raw, &got); err != nil || got != want {
					t.Errorf("status record u %s = %s (%v), want %d", key, raw, err, want)
				}
			}
			var resets string
			if raw, ok := record["quota_resets_at"]; !ok {
				t.Errorf("status record u has no quota_resets_at member")
			} else if err := json.Unmarshal(raw, &resets); err != nil || resets != uResets.UTC().Format(time.RFC3339) {
				t.Errorf("status record u quota_resets_at = %s (%v), want %s", raw, err, uResets.UTC().Format(time.RFC3339))
			}
		case "v":
			for _, key := range []string{"quota", "quota_used", "quota_resets_at"} {
				if _, ok := record[key]; ok {
					t.Errorf("status record v holds %q without a quota", key)
				}
			}
		}
	}
	rc.c.RelayClientClose(t, "hostA", accept)
	rc.c.RelayClientClose(t, "hostA", leg)

	// With the relay stopped, the saved usage does not carry the limit.
	rn.Stop(t, syscall.SIGTERM)
	list = rn.Command(t, "user", "list")
	if list.ExitCode != 0 {
		t.Fatalf("peers-relay user list with no relay running: exit code %d: %s%s", list.ExitCode, list.Stdout, list.Stderr)
	}
	checkTextRow(t, list.Stdout, "u", "-")
	stoppedJSON := rn.Command(t, "user", "list", "--json")
	if stoppedJSON.ExitCode != 0 {
		t.Fatalf("peers-relay user list --json with no relay running: exit code %d: %s%s", stoppedJSON.ExitCode, stoppedJSON.Stdout, stoppedJSON.Stderr)
	}
	if strings.Contains(stoppedJSON.Stdout, `"quota"`) {
		t.Errorf("user list --json with no relay running carries a quota member: %s", stoppedJSON.Stdout)
	}
}
