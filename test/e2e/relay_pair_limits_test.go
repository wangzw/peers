//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	rplRelayName = "r"
	// rplQuietWindow covers the dialer's longest reconnect wait plus the
	// project-wide three-second margin, the window in which no automatic retry
	// may reach the relay after a refusal.
	rplQuietWindow = harness.FastReconnectMax + 3*time.Second
	// rplFaultyAddr is where the scripted relay for the per-user and relay-wide
	// refusals listens on relay1.
	rplFaultyAddr = "39994"
)

// TestRelayPairingLimitRefusals checks that a pairing through a relay fails for
// a limit at the relay: the dialer's relay user over its relayed connections,
// the target's relay user over its own, the other per-user limits a dialing
// relay user can exceed, and the relay-wide relayed-connection limit. A refusal
// of the dialer's own limit names the limit and, when the relay reported it, its
// value; the target's refusal reports that the relay cannot join and names
// neither relay user nor the target's limit; none is retried automatically.
func TestRelayPairingLimitRefusals(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(4, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB", "hostC", "hostD"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{
		ConfigYAML: "user_limits:\n  alice:\n    relayed_connections: 1\n  bob:\n    relayed_connections: 1\n",
	})
	// The scripted relay answers a dial with each refusal the relay reports for
	// a limit, so the Broker's text for each reason is checked one code at a
	// time. The relay's own accounting of these limits is proven by the
	// relay-side registration tests.
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net")}})
	if err != nil {
		t.Fatalf("issuing the scripted relay certificate: %v", err)
	}
	faulty := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
		Listen:  net.JoinHostPort(c.Addr("relay1", "net"), rplFaultyAddr),
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
	// The values the Broker names for the dialer's own limits are the ones this
	// relay's GET /v2/me reports, so the test reads them from the same answer.
	me := c.ProbeRelay(t, "hostD", harness.RelayProbe{
		Addr:       faulty.Addr(),
		RootCAsPEM: ca.CertPEM(),
		KeyOnly:    true,
		APIKey:     relayKeyOf("b"),
		Timeout:    10 * time.Second,
	})
	if me.Answer != "ok" {
		t.Fatalf("the scripted relay answers GET /v2/me with %q, want ok", me.Answer)
	}
	// The dialer's own limits are the ones the relay reports to that dialer's
	// relay user, so the dial-rate case reads the value from a probe presenting
	// hostC's key, the key that case dials with.
	meC := c.ProbeRelay(t, "hostC", harness.RelayProbe{
		Addr:       faulty.Addr(),
		RootCAsPEM: ca.CertPEM(),
		KeyOnly:    true,
		APIKey:     relayKeyOf("c"),
		Timeout:    10 * time.Second,
	})
	if meC.Answer != "ok" {
		t.Fatalf("the scripted relay answers GET /v2/me to hostC's key with %q, want ok", meC.Answer)
	}
	// The scripted relay reports the same relayed-connection limit for every
	// user. The pending-dials case needs the target's limit at least 18, so that
	// the dialer's share of the target's connections cannot refuse the dial
	// first.
	if me.Limits.RelayedConnections < 18 {
		t.Fatalf("the scripted relay reports %d relayed connections; the pending-dials case needs at least 18", me.Limits.RelayedConnections)
	}

	relay1.AddUser(t, "alice")
	keyA1, _ := relay1.IssueKey(t, "alice")
	relay1.AddUser(t, "bob")
	keyB, _ := relay1.IssueKey(t, "bob")
	relay1.AddUser(t, "carol")
	keyC1, _ := relay1.IssueKey(t, "carol")
	rplWaitKeys(t, relay1, 3)

	hostA, hostB, hostC, hostD := c.Node("hostA"), c.Node("hostB"), c.Node("hostC"), c.Node("hostD")
	rplStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rplRelayName, Address: relay1.Address(), APIKey: keyA1, Register: true},
		harness.RelayEntry{Name: "faulty", Address: faulty.Addr(), APIKey: relayKeyOf("a"), Register: true},
	))
	rplStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rplRelayName, Address: relay1.Address(), APIKey: keyB, Register: false},
	))
	rplStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rplRelayName, Address: relay1.Address(), APIKey: keyC1, Register: false},
		harness.RelayEntry{Name: "faulty", Address: faulty.Addr(), APIKey: relayKeyOf("c"), Register: false},
	))
	rplStartBroker(t, hostD, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rplRelayName, Address: relay1.Address(), APIKey: keyB, Register: false},
		harness.RelayEntry{Name: "faulty", Address: faulty.Addr(), APIKey: relayKeyOf("b"), Register: false},
	))
	rplWaitRegistered(t, relay1, 1)
	rweWaitRegistered(t, faulty, rsRendezvousID(t, faulty.Addr(), rsIdentityFingerprint(t, hostA)))

	opA := rplOperator(t, hostA)
	defer opA.End(t)
	opB := rplOperator(t, hostB)
	defer opB.End(t)
	opC := rplOperator(t, hostC)
	defer opC.End(t)
	opD := rplOperator(t, hostD)
	defer opD.End(t)

	// Pair B with A through relay1 and keep the link relayed, so the dialer's
	// and the target's relay users each hold one relayed connection: bob's user
	// at its limit, alice's user at its own.
	c.BlockPair(t, "hostA", "hostB")
	key := rplCreateKey(t, opA)
	r := opB.Call(t, "connect_broker", map[string]any{"address": rplAddressAt(t, key, relay1.Address()), "key": key.Key})
	r.MustOK(t)
	rplWaitConnected(t, hostA, "hostB.peer")
	rplWaitConnected(t, hostB, "hostA.peer")

	const limitReason = "relay refused: this relay user exceeded a limit"
	const cannotJoinReason = "relay cannot join the connection at this time"

	t.Run("REQ-relay-016 the dialer's relay user is over a limit", func(t *testing.T) {
		key := rplCreateKey(t, opA)
		address := rplAddressAt(t, key, relay1.Address())
		dials := rplRelayDialRequests(t, relay1.Gateway())
		// bob's relay user holds its one relayed connection to this pairing, and
		// the relay names that limit and its value in the refusal.
		rplCase(t, "the dialer's relay user", hostD, opD, address, key.Key, limitReason, "relayed connections (1)")
		rplNoRetry(t, "the dialer's relay user", dials)
	})

	t.Run("REQ-relay-016 the target's relay user is over a limit", func(t *testing.T) {
		key := rplCreateKey(t, opA)
		address := rplAddressAt(t, key, relay1.Address())
		dials := rplRelayDialRequests(t, relay1.Gateway())
		text := rplCase(t, "the target's relay user", hostC, opC, address, key.Key, cannotJoinReason)
		rplNoSecrets(t, "the target's relay user", text)
		rplNoRetry(t, "the target's relay user", dials)
	})

	// The remaining cases exhaust each other limit the relay can refuse a dial
	// with: the per-user limits the dialer's relay user can exceed when dialing
	// and the relay-wide relayed-connection limit. Each runs against the
	// scripted relay, which answers the dial with the refusal the product relay
	// sends in that case.
	//
	// A refusal that states a wait, the two rate limits, makes the Broker wait
	// before it dials that relay entry or rendezvous id again, so each such case
	// runs last for its dialer and on a dialer of its own. After it, that dialer
	// dials the scripted relay no more.
	perLimit := []struct {
		name       string
		host       *harness.Node
		session    *harness.Session
		limit      relayproto.Limit
		code       relayproto.Code
		phrase     string
		retryAfter time.Duration
	}{
		{
			name:    "pending dials",
			host:    hostD,
			session: opD,
			limit:   relayproto.LimitPendingDials,
			code:    relayproto.CodeUserLimit,
			phrase:  "pending dials to one relay user",
		},
		{
			name:    "share of the target's relayed connections",
			host:    hostD,
			session: opD,
			limit:   relayproto.LimitTargetShare,
			code:    relayproto.CodeUserLimit,
			phrase:  "share of one relay user's relayed connections",
		},
		{
			name:    "relay full",
			host:    hostD,
			session: opD,
			limit:   relayproto.LimitMaxRelayedConnections,
			code:    relayproto.CodeRelayFull,
			phrase:  "relay is full",
		},
		{
			name:       "attempts per minute",
			host:       hostD,
			session:    opD,
			limit:      relayproto.LimitAttemptsPerMinute,
			code:       relayproto.CodeUserLimit,
			phrase:     fmt.Sprintf("attempts per minute (%d)", me.Limits.AttemptsPerMinute),
			retryAfter: 30 * time.Second,
		},
		{
			name:       "dials to this target per minute",
			host:       hostC,
			session:    opC,
			code:       relayproto.CodeDialRateLimited,
			phrase:     fmt.Sprintf("dials to this target per minute (%d)", meC.Limits.DialsPerTargetPerMinute),
			retryAfter: 30 * time.Second,
		},
	}
	for _, tc := range perLimit {
		tc := tc
		t.Run("REQ-relay-016 and REQ-relay-051 "+tc.name, func(t *testing.T) {
			faulty.RefuseEndpoint(t, "dials", harness.FaultyRefusal{
				Code:       string(tc.code),
				Limit:      string(tc.limit),
				RetryAfter: tc.retryAfter,
			})
			defer faulty.RefuseEndpoint(t, "dials", harness.FaultyRefusal{})
			key := rplCreateKey(t, opA)
			address := rplAddressAt(t, key, faulty.Addr())
			dials := rplFaultyDialRequests(t, faulty)
			want := []string{tc.phrase}
			if tc.code == relayproto.CodeUserLimit || tc.code == relayproto.CodeDialRateLimited {
				want = append([]string{limitReason}, want...)
			}
			text := rplCase(t, tc.name, tc.host, tc.session, address, key.Key, want...)
			rplAssertNoValue(t, tc.name, text, tc.phrase)
			rplNoRetry(t, tc.name, dials)
		})
	}
}

// rplCannotJoinLimitNames are the limit names a cannot-join refusal must not
// state: it answers a dialer whose target's relay user is at a limit, and a
// limit name would tell the dialer which of the target's limits it reached.
var rplCannotJoinLimitNames = []string{
	"registrations",
	"relayed connections",
	"attempts per minute",
	"pending dials",
	"share of one relay user",
	"control-plane connections",
}

// rplAssertNoValue checks that the refusal states phrase without a value in
// parentheses after it, as a limit derived from another relay user's setting
// must. The MCP result ends the refusal with " (code: ...)", which is not a
// limit value, so only the text between the phrase and that suffix is checked.
func rplAssertNoValue(t *testing.T, name, text, phrase string) {
	t.Helper()
	for _, line := range strings.Split(text, "\n") {
		at := strings.Index(line, phrase)
		if at < 0 {
			continue
		}
		after := line[at+len(phrase):]
		// A value would open a parenthesized group right after the phrase; the
		// MCP result's " (code: ...)" suffix is not one.
		if !strings.HasPrefix(after, " (") || strings.HasPrefix(after, " (code:") {
			continue
		}
		t.Fatalf("%s: the refusal %q states a value after %q, want none", name, text, phrase)
	}
}

// rplCase runs one refusal through connect_broker and peers broker connect,
// requires every want phrase in both results, and returns their text.
func rplCase(t *testing.T, name string, host *harness.Node, session *harness.Session, address, key string, want ...string) string {
	t.Helper()

	tool := session.Call(t, "connect_broker", map[string]any{"address": address, "key": key})
	if !tool.IsError {
		t.Fatalf("%s: connect_broker succeeded: %s", name, tool.Text)
	}
	tool.MustCode(t, "relay_failed")
	for _, phrase := range want {
		if !strings.Contains(tool.Text, phrase) {
			t.Fatalf("%s: the tool result %q does not state %q", name, tool.Text, phrase)
		}
	}

	res := host.Exec(t, []string{"/usr/local/bin/peers", "broker", "connect", address, "--key", key}, nil)
	if res.ExitCode == 0 {
		t.Fatalf("%s: peers broker connect succeeded: %s", name, res.Stdout)
	}
	combined := res.Stdout + res.Stderr
	if !strings.Contains(combined, "relay_failed") {
		t.Fatalf("%s: peers broker connect printed %q, want relay_failed", name, combined)
	}
	for _, phrase := range want {
		if !strings.Contains(combined, phrase) {
			t.Fatalf("%s: peers broker connect printed %q, want it to state %q", name, combined, phrase)
		}
	}
	return tool.Text + "\n" + combined
}

// rplNoSecrets checks that a cannot-join refusal names neither relay user nor
// the target's limit.
func rplNoSecrets(t *testing.T, name, text string) {
	t.Helper()
	forbidden := []string{"alice", "bob", "carol", "relayed_connections", "max_connections", "user_limits"}
	forbidden = append(forbidden, rplCannotJoinLimitNames...)
	for _, word := range forbidden {
		if strings.Contains(text, word) {
			t.Fatalf("%s: the refusal %q names %q", name, text, word)
		}
	}
}

// rplNoRetry checks that no new POST /v2/dials request reaches the relay during
// the quiet window after the refusals. A reader error counts as a non-matching
// sample rather than failing the test in the middle of the window.
func rplNoRetry(t *testing.T, name string, dials func() (int, error)) {
	t.Helper()
	before, err := dials()
	if err != nil {
		t.Fatalf("%s: reading the dial count before the quiet window: %v", name, err)
	}
	harness.Consistently(t, rplQuietWindow, "no automatic retry of the refused pairing", func() (bool, string) {
		now, err := dials()
		if err != nil {
			return false, err.Error()
		}
		return now == before, fmt.Sprintf("%d new POST %s requests reached the relay", now-before, relayproto.PathDials)
	})
}

// rplRelayDialRequests returns a reader of the POST /v2/dials requests a real
// relay's gateway read.
func rplRelayDialRequests(t *testing.T, gateway *harness.TestGateway) func() (int, error) {
	t.Helper()
	prefix := "POST " + relayproto.PathDials + " "
	return func() (int, error) {
		lines, err := gateway.RequestLinesOK()
		if err != nil {
			return 0, err
		}
		n := 0
		for _, line := range lines {
			if strings.HasPrefix(line, prefix) {
				n++
			}
		}
		return n, nil
	}
}

// rplFaultyDialRequests returns a reader of the dial requests a scripted relay
// handled.
func rplFaultyDialRequests(t *testing.T, faulty *harness.FaultyRelay) func() (int, error) {
	t.Helper()
	return func() (int, error) {
		n := 0
		for _, leg := range faulty.Legs(t) {
			if leg.Kind == "dials" {
				n++
			}
		}
		return n, nil
	}
}

func rplCreateKey(t *testing.T, session *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := session.Call(t, "create_pairing_key", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func rplAddressAt(t *testing.T, key mcpserver.CreatePairingKeyOut, relayAddr string) string {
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

func rplStartBroker(t *testing.T, host *harness.Node, config string, relays ...string) {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: strings.Join(relays, "")})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

func rplOperator(t *testing.T, host *harness.Node) *harness.Session {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

func rplWaitKeys(t *testing.T, relay *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay adopts its issued keys", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Keys >= want, fmt.Sprintf("%d keys", status.Keys)
	})
}

func rplWaitRegistered(t *testing.T, relay *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the Broker registers at the relay", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations >= want, fmt.Sprintf("%d registrations", status.Registrations)
	})
}

func rplWaitConnected(t *testing.T, host *harness.Node, alias string) {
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
