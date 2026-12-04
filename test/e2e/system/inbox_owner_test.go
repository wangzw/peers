//go:build e2e

package e2e

import (
	"bufio"
	"net"
	"os"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// inboxWriteBound bounds the wait for the inbox connection and its credential
// read; no product timer governs either, so it uses the tree's fallback.
const inboxWriteBound = harness.EventTimeout

// TestREQAgentMessaging074_SystemBrokerWritesFromSessionMCP checks that on a
// system Broker the connection that writes a message into another account's
// inbox socket belongs to that session's MCP server process, not the Broker
// process.
func TestREQAgentMessaging074_SystemBrokerWritesFromSessionMCP(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	broker := syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")

	const socketPath = "/tmp/ap-agent074-recv.sock"
	_ = os.Remove(socketPath)
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	if err != nil {
		t.Fatalf("listening on %s: %v", socketPath, err)
	}
	t.Cleanup(func() {
		_ = listener.Close()
		_ = os.Remove(socketPath)
	})
	otherUID := syscontainer.AccountUID(t, "other")
	if err := os.Lchown(socketPath, int(otherUID), -1); err != nil {
		t.Fatalf("lchown %s to other: %v", socketPath, err)
	}

	other := syscontainer.NewSession(t, "other", "recv", syscontainer.WithSocket(socketPath))
	e2eSysWaitRegistered(t, other)
	sender := syscontainer.NewSession(t, "peer", "send")
	e2eSysWaitRegistered(t, sender)
	const topic = "e2e/inbox-writer"
	e2eSysJoinTopic(t, other, topic)
	e2eSysJoinTopic(t, sender, topic)
	otherSelf := e2eSysSelfAddress(t, other)
	senderSelf := e2eSysSelfAddress(t, sender)
	e2eSysWaitVisible(t, other, topic, senderSelf)
	e2eSysWaitVisible(t, sender, topic, otherSelf)

	mcpPID := syscontainerMCPPID(t, "other")
	if mcpPID == broker.PID {
		t.Fatalf("the session's MCP server process and the Broker share pid %d", mcpPID)
	}

	type credentials struct {
		pid int
		uid uint32
		err error
	}
	got := make(chan credentials, 1)
	go func() {
		conn, err := listener.AcceptUnix()
		if err != nil {
			got <- credentials{err: err}
			return
		}
		defer func() { _ = conn.Close() }()
		pid, err := unixPeerPID(conn)
		uid, uidErr := unixPeerUID(conn)
		if err == nil && uidErr != nil {
			err = uidErr
		}
		if err == nil {
			// Read the frame so the writer's wait for the receiver's close
			// completes.
			_ = conn.SetReadDeadline(time.Now().Add(inboxWriteBound))
			_, _ = bufio.NewReader(conn).ReadString('\n')
		}
		got <- credentials{pid: pid, uid: uid, err: err}
	}()

	if text, isError := sender.Call(t, "send_message",
		map[string]any{"to": otherSelf, "message": "inbox writer probe"}); isError {
		t.Fatalf("send_message to %s: %s", otherSelf, text)
	}

	select {
	case res := <-got:
		if res.err != nil {
			t.Fatalf("reading the inbox connection's credentials: %v", res.err)
		}
		t.Logf("the inbox write ran as pid %d (the MCP server is %d, the Broker is %d)", res.pid, mcpPID, broker.PID)
		if res.pid == broker.PID {
			t.Errorf("the inbox writer is the Broker process %d, want the session's MCP server process %d", broker.PID, mcpPID)
		}
		if res.pid != mcpPID {
			t.Errorf("the inbox writer pid = %d, want the session's MCP server process %d (the Broker is %d)", res.pid, mcpPID, broker.PID)
		}
		if res.uid != otherUID {
			t.Errorf("the inbox writer uid = %d, want %d (other)", res.uid, otherUID)
		}
	case <-time.After(inboxWriteBound):
		t.Fatalf("no connection reached the inbox socket %s within %s", socketPath, inboxWriteBound)
	}
}

// syscontainerMCPPID returns the pid of the one MCP server process running as
// account.
func syscontainerMCPPID(t *testing.T, account string) int {
	t.Helper()

	uid := syscontainer.AccountUID(t, account)
	var pids []int
	for _, proc := range syscontainer.Pids("peers", "mcp") {
		if proc.UID == uid {
			pids = append(pids, proc.PID)
		}
	}
	if len(pids) != 1 {
		t.Fatalf("account %s has %d MCP server processes, want 1: %v", account, len(pids), pids)
	}
	return pids[0]
}
