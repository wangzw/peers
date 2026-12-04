//go:build e2e

package e2e

import (
	"fmt"
	"strconv"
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
// The check reads the client's own sockets rather than the host's, because the
// host's Broker does connect to the relay for the relayed link. To show the
// check discriminates, the same sampling runs against the Broker process, which
// holds the relayed connection, and must find it.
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
	rcjStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		relay.Entry("r", keyA, true, false))))
	brokerB := rcjStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		relay.Entry("r", keyB, false, false))))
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
	// The Broker on B holds the relayed connection; the sampling must find it.
	brokerConns := rcjConnsToRelay(t, hostB, brokerB.PID, relayAddr)
	if len(brokerConns) == 0 {
		t.Fatalf("the Broker process %d holds no connection to %s; the socket check would not discriminate", brokerB.PID, relayAddr)
	}

	sent := "relay-chat-outgoing"
	reply := "relay-chat-reply"

	// Send from the client and let the reply arrive while sampling the client's
	// sockets on every step.
	send := chatOp(t, chat, map[string]any{"op": "send", "to": workerOut.Self, "text": sent})
	chatMustOK(t, send)
	rcjSampleFor(t, hostB, chat.PID(), relayAddr, time.Second)
	chatExpectFrame(t, worker, self, sent)

	chatSendFromWorker(t, worker, self, reply)
	rcjSampleUntilLine(t, hostB, chat.PID(), relayAddr, chat, func(ev chatEvent) bool {
		return ev.Type == "message" && strings.Contains(ev.Text, reply)
	})
	message := chatExpectMessage(t, chat, reply)
	if !senderFieldHas(t, message.From, workerOut.Self) {
		t.Fatalf("the reply is from %q, want %q and a fingerprint", message.From, workerOut.Self)
	}
}

// rcjConnsToRelay returns the established sockets of pid whose peer is
// relayAddr, as ss prints them.
func rcjConnsToRelay(t *testing.T, host *harness.Node, pid int, relayAddr string) []string {
	t.Helper()
	res := host.Exec(t, []string{"ss", "-Htnp"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("ss -Htnp exited %d: %s", res.ExitCode, res.Stderr)
	}
	pidField := "pid=" + strconv.Itoa(pid)
	var conns []string
	for _, line := range strings.Split(res.Stdout, "\n") {
		if !strings.Contains(line, pidField) {
			continue
		}
		fields := strings.Fields(line)
		// The local and peer addresses are the fourth and fifth fields of an
		// `ss -Htnp` line.
		if len(fields) < 5 {
			continue
		}
		if fields[4] == relayAddr {
			conns = append(conns, line)
		}
	}
	return conns
}

// rcjSampleUntilLine samples the client's sockets until a line-mode record
// matches, failing when any sample finds a connection to the relay.
func rcjSampleUntilLine(t *testing.T, host *harness.Node, pid int, relayAddr string, chat *harness.Chat, match func(chatEvent) bool) {
	t.Helper()
	deadline := time.Now().Add(harness.EventTimeout)
	for {
		rcjAssertNoConns(t, host, pid, relayAddr)
		if rcjHasLine(chat, match) {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("the expected record did not appear within %s; lines so far: %q", harness.EventTimeout, chat.Lines())
		}
		time.Sleep(harness.PollInterval)
	}
}

// rcjSampleFor samples the client's sockets for one window.
func rcjSampleFor(t *testing.T, host *harness.Node, pid int, relayAddr string, window time.Duration) {
	t.Helper()
	deadline := time.Now().Add(window)
	for {
		rcjAssertNoConns(t, host, pid, relayAddr)
		if !time.Now().Before(deadline) {
			return
		}
		time.Sleep(harness.PollInterval)
	}
}

func rcjAssertNoConns(t *testing.T, host *harness.Node, pid int, relayAddr string) {
	t.Helper()
	if conns := rcjConnsToRelay(t, host, pid, relayAddr); len(conns) > 0 {
		t.Fatalf("the chat client %d holds a connection to %s: %v", pid, relayAddr, conns)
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

func rcjStartBroker(t *testing.T, host *harness.Node, config string) harness.BrokerStart {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config})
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
