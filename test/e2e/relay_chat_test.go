//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestRelayChatClientStaysLocal checks REQ-human-channel-033: the chat client
// on one host exchanges messages with an agent on a host paired through a
// relay, and the client process itself opens no connection to the relay.
//
// The check reads the dial proxy's record rather than the host's sockets. Only
// a dial that goes through internal/netdial crosses the proxy, and the
// checkdials lint (make lint) requires product code to dial TCP only through
// netdial, so the client's pid must not appear against the relay's address. The
// host's Broker does connect to the relay for the relayed link, so to show the
// check discriminates, the same lookup against the Broker's pid must find it.
func TestRelayChatClientStaysLocal(t *testing.T) {
	t.Parallel()

	const topic = "relay-chat-topic"

	c := harness.Up(t, harness.TopoRelay(2, 1))
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}

	relay.AddUser(t, "alice")
	keyA, _ := relay.IssueKey(t, "alice")
	relay.AddUser(t, "bob")
	keyB, _ := relay.IssueKey(t, "bob")
	rcjWaitKeys(t, relay)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	rcjStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		relay.Entry("r", keyA, true)))
	brokerB := rcjStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		relay.Entry("r", keyB, false)))
	rcjWaitRegistered(t, relay)

	opA := rcjOperator(t, hostA)
	defer opA.End(t)
	opB := rcjOperator(t, hostB)
	defer opB.End(t)

	// No direct path: the link must be relayed, so the Broker on B holds a
	// connection to the relay and the chat client must not.
	c.BlockPair(t, "hostA", "hostB")
	key := rcjCreateKey(t, opA)
	address := rcjRelayAddress(t, key)
	r := opB.Call(t, "connect_broker", map[string]any{"address": address, "key": key.Key})
	r.MustOK(t)
	rcjWaitConnected(t, hostA, "hostB.peer")
	rcjWaitConnected(t, hostB, "hostA.peer")

	wsA := hostA.Workspace(t, "plain", "", "")
	wsB := hostB.Workspace(t, "plain", "", "")
	worker, workerOut := chatWorker(t, hostA, "worker", wsA)
	defer worker.End(t)
	chatJoinTopic(t, worker, topic)

	chat, _ := chatStartNew(t, hostB, "alice", wsB)
	defer chatStop(t, chat)
	self := chatSelf(t, chat).SelfAddress
	chatJoin(t, chat, topic)
	chatWaitVisible(t, worker, "alice")

	relayAddr := relay.Address()
	proxy := c.DialProxy(t, "hostB")
	// The Broker on B dials the relay for the relayed link; the lookup must find
	// it.
	brokerConns := rcjProxyConnsToRelay(t, proxy, brokerB.PID, relayAddr)
	if len(brokerConns) == 0 {
		t.Fatalf("the Broker process %d has no dial proxy attempt to %s; the record would not discriminate", brokerB.PID, relayAddr)
	}

	sent := "relay-chat-outgoing"
	reply := "relay-chat-reply"

	// Send from the client and let the reply arrive while sampling the proxy's
	// record on every step.
	send := chatOp(t, chat, map[string]any{"op": "send", "to": workerOut.Self, "text": sent})
	chatMustOK(t, send)
	rcjSampleProxyFor(t, proxy, chat.PID(), relayAddr, time.Second)
	chatExpectFrame(t, worker, self, sent)

	chatSendFromWorker(t, worker, self, reply)
	rcjSampleProxyUntilLine(t, proxy, chat.PID(), relayAddr, chat, func(ev chatEvent) bool {
		return ev.Type == "message" && strings.Contains(ev.Text, reply)
	})
	message := chatExpectMessage(t, chat, reply)
	if !senderFieldHas(t, message.From, workerOut.Self) {
		t.Fatalf("the reply is from %q, want %q and a fingerprint", message.From, workerOut.Self)
	}
	rcjAssertNoProxyConns(t, proxy, chat.PID(), relayAddr)
}

// rcjProxyConnsToRelay returns the dial proxy attempts pid made to relayAddr.
func rcjProxyConnsToRelay(t *testing.T, proxy *harness.DialProxy, pid int, relayAddr string) []harness.DialConn {
	t.Helper()
	var conns []harness.DialConn
	for _, conn := range proxy.Conns(relayAddr, true) {
		if conn.PID == pid {
			conns = append(conns, conn)
		}
	}
	return conns
}

// rcjSampleProxyUntilLine samples the dial proxy until a line-mode record
// matches, failing when any sample finds an attempt from pid to relayAddr.
func rcjSampleProxyUntilLine(t *testing.T, proxy *harness.DialProxy, pid int, relayAddr string, chat *harness.Chat, match func(chatEvent) bool) {
	t.Helper()
	deadline := time.Now().Add(harness.EventTimeout)
	for {
		rcjAssertNoProxyConns(t, proxy, pid, relayAddr)
		if rcjHasLine(chat, match) {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("the expected record did not appear within %s; lines so far: %q", harness.EventTimeout, chat.Lines())
		}
		time.Sleep(harness.PollInterval)
	}
}

// rcjSampleProxyFor samples the dial proxy for one window.
func rcjSampleProxyFor(t *testing.T, proxy *harness.DialProxy, pid int, relayAddr string, window time.Duration) {
	t.Helper()
	deadline := time.Now().Add(window)
	for {
		rcjAssertNoProxyConns(t, proxy, pid, relayAddr)
		if !time.Now().Before(deadline) {
			return
		}
		time.Sleep(harness.PollInterval)
	}
}

func rcjAssertNoProxyConns(t *testing.T, proxy *harness.DialProxy, pid int, relayAddr string) {
	t.Helper()
	if conns := rcjProxyConnsToRelay(t, proxy, pid, relayAddr); len(conns) > 0 {
		t.Fatalf("the chat client %d dialed %s: %+v", pid, relayAddr, conns)
	}
}

// rcjHasLine reports whether any line the chat process wrote matches.
func rcjHasLine(chat *harness.Chat, match func(chatEvent) bool) bool {
	for _, line := range chat.Lines() {
		ev, ok := chatParse(line)
		if ok && match(ev) {
			return true
		}
	}
	return false
}

func rcjStartBroker(t *testing.T, host *harness.Node, config string, relays ...string) harness.BrokerStart {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: strings.Join(relays, "")})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	return start
}

func rcjOperator(t *testing.T, host *harness.Node) *harness.Session {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

func rcjCreateKey(t *testing.T, session *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := session.Call(t, "create_pairing_key", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func rcjRelayAddress(t *testing.T, key mcpserver.CreatePairingKeyOut) string {
	t.Helper()
	for _, address := range key.Addresses {
		if strings.Contains(address, "relay://") {
			return address
		}
	}
	t.Fatalf("the pairing key shows no relay address: %v", key.Addresses)
	return ""
}

func rcjWaitConnected(t *testing.T, host *harness.Node, alias string) {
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

func rcjWaitKeys(t *testing.T, relay *harness.RelayNode) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay adopts both issued keys", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Keys >= 2, fmt.Sprintf("%d keys", status.Keys)
	})
}

func rcjWaitRegistered(t *testing.T, relay *harness.RelayNode) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the Broker registers at the relay", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations >= 1, fmt.Sprintf("%d registrations", status.Registrations)
	})
}
