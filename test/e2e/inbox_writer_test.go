//go:build e2e && linux

package e2e

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestREQAgentMessaging074_UserBrokerWritesFromSessionMCP checks that on a
// user Broker the connection that writes a message into the session's inbox
// socket belongs to that session's MCP server process, not the Broker process.
func TestREQAgentMessaging074_UserBrokerWritesFromSessionMCP(t *testing.T) {
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "inbox-writer"})
	listen := host.FreeAddr(t)
	host.WriteConfig(t, "broker:\n  listen: "+yamlString(listen)+"\n")
	start := host.StartBroker(t, harness.BrokerSpec{})
	if !start.Running {
		t.Fatalf("the user Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}

	dir, err := os.MkdirTemp("/tmp", "ap-agent074-inbox-")
	if err != nil {
		t.Fatalf("creating the inbox socket directory: %v", err)
	}
	socketPath := filepath.Join(dir, "inbox.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	if err != nil {
		t.Fatalf("listening on %s: %v", socketPath, err)
	}
	t.Cleanup(func() {
		_ = listener.Close()
		_ = os.Remove(socketPath)
		_ = os.RemoveAll(dir)
	})

	receiver := host.StartSession(t, harness.SessionSpec{
		Name:       "receiver",
		StartMCP:   true,
		NoBind:     true,
		SocketPath: socketPath,
	})
	sender := host.StartSession(t, harness.SessionSpec{Name: "sender", StartMCP: true})

	const topic = "e2e/inbox-writer"
	receiverSelf := bpSelfAddress(t, receiver)
	senderSelf := bpSelfAddress(t, sender)
	bpJoinTopic(t, receiver, topic)
	bpJoinTopic(t, sender, topic)
	bpWaitVisible(t, receiver, senderSelf)
	bpWaitVisible(t, sender, receiverSelf)

	mcpPID := inboxWriterMCPPID(t, host, socketPath)
	if mcpPID == start.PID {
		t.Fatalf("the session's MCP server process and the Broker share pid %d", mcpPID)
	}

	type credentials struct {
		pid int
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
		pid, err := inboxPeerPID(conn)
		if err == nil {
			// Read the frame so the writer's wait for the receiver's close
			// completes.
			_ = conn.SetReadDeadline(time.Now().Add(harness.EventTimeout))
			_, _ = bufio.NewReader(conn).ReadString('\n')
		}
		got <- credentials{pid: pid, err: err}
	}()

	body := fmt.Sprintf("inbox-writer-%d", time.Now().UnixNano())
	sent := sender.Call(t, "send_message", map[string]any{"to": receiverSelf, "message": body})
	sent.MustOK(t)

	select {
	case res := <-got:
		if res.err != nil {
			t.Fatalf("reading the inbox connection's credentials: %v", res.err)
		}
		t.Logf("the inbox write ran as pid %d (the MCP server is %d, the Broker is %d)", res.pid, mcpPID, start.PID)
		if res.pid == start.PID {
			t.Errorf("the inbox writer is the Broker process %d, want the session's MCP server process %d", start.PID, mcpPID)
		}
		if res.pid != mcpPID {
			t.Errorf("the inbox writer pid = %d, want the session's MCP server process %d (the Broker is %d)", res.pid, mcpPID, start.PID)
		}
	case <-time.After(harness.EventTimeout):
		t.Fatalf("no connection reached the inbox socket %s within %s", socketPath, harness.EventTimeout)
	}
}

// inboxWriterMCPPID returns the pid of the MCP server process that registers
// with the inbox socket at socketPath.
func inboxWriterMCPPID(t *testing.T, host *harness.Node, socketPath string) int {
	t.Helper()

	home := host.AccountHome()
	procs, err := node.ListProcs(func(p node.Proc) bool {
		if p.Env["PEERS_TEST_HOME"] != home {
			return false
		}
		if len(p.Args) < 2 || p.Args[1] != "mcp" {
			return false
		}
		return p.Env["CLAUDE_CODE_MESSAGING_SOCKET"] == socketPath
	})
	if err != nil {
		t.Fatalf("listing the node's MCP server processes: %v", err)
	}
	if len(procs) != 1 {
		t.Fatalf("the node has %d MCP server processes for %s, want 1: %+v", len(procs), socketPath, procs)
	}
	return procs[0].PID
}

// inboxPeerPID reads the pid of the process on the other end of a Unix
// connection with SO_PEERCRED.
func inboxPeerPID(conn *net.UnixConn) (int, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, err
	}
	var cred *unix.Ucred
	var credErr error
	if err := raw.Control(func(fd uintptr) {
		cred, credErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil {
		return 0, err
	}
	if credErr != nil {
		return 0, credErr
	}
	return int(cred.Pid), nil
}
