package node

import (
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"slices"
	"testing"
	"time"
)

// TestHoldPortAndReachable checks that a held port is reachable, that a closed
// listener stops accepting (Accept returns net.ErrClosed) and that port zero is
// not reported reachable.
func TestHoldPortAndReachable(t *testing.T) {
	listener, err := HoldPort("127.0.0.1:0")
	if err != nil {
		t.Fatalf("node: HoldPort: %v", err)
	}
	addr := listener.Addr().String()

	if !TCPReachable(addr, 2*time.Second) {
		t.Fatalf("node: %s is not reachable while the port is held", addr)
	}
	conn, err := OpenConn(addr, 2*time.Second)
	if err != nil {
		t.Fatalf("node: OpenConn: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("node: closing connection: %v", err)
	}

	tcp, ok := listener.(*net.TCPListener)
	if !ok {
		t.Fatalf("node: HoldPort returned %T, want a TCP listener", listener)
	}
	// Accept after Close directly proves the socket stopped accepting; dialing
	// the released address would also succeed if another process took the port.
	// The deadline makes a Close that does nothing fail rather than block.
	if err := tcp.SetDeadline(time.Now().Add(eventTimeout)); err != nil {
		t.Fatalf("node: setting the accept deadline: %v", err)
	}
	if err := listener.Close(); err != nil {
		t.Fatalf("node: closing listener: %v", err)
	}
	if _, err := listener.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("node: Accept after the listener closed = %v, want net.ErrClosed", err)
	}

	// Port zero is never assigned to a listener, so this address is guaranteed
	// unreachable without a released ephemeral port staying free.
	if TCPReachable("127.0.0.1:0", 2*time.Second) {
		t.Fatal("node: 127.0.0.1:0 is reported reachable")
	}
}

// TestAgentWriteConn checks that WriteConn delivers bytes on a connection
// OpenConn opened and fails for an unknown id.
func TestAgentWriteConn(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("node: listening on a loopback port: %v", err)
	}
	defer func() { _ = listener.Close() }()

	received := make(chan []byte, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			received <- nil
			return
		}
		defer func() { _ = conn.Close() }()
		buf := make([]byte, 5)
		if _, err := io.ReadFull(conn, buf); err != nil {
			received <- nil
			return
		}
		received <- buf
	}()

	tb := NewTB("conn-write", t.TempDir())
	agent := NewAgent(tb, BaseEnv{Home: t.TempDir()}, "", t.TempDir())
	defer func() { _ = agent.Close() }()

	id, err := agent.OpenConn(listener.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("node: OpenConn: %v", err)
	}
	if err := agent.WriteConn(id, []byte("hello")); err != nil {
		t.Fatalf("node: WriteConn: %v", err)
	}
	select {
	case got := <-received:
		if string(got) != "hello" {
			t.Fatalf("node: the peer received %q, want %q", got, "hello")
		}
	case <-time.After(eventTimeout):
		t.Fatal("node: the peer did not receive the written bytes")
	}
	if err := agent.WriteConn("missing", []byte("x")); err == nil {
		t.Fatal("node: WriteConn accepted an unknown connection id")
	}
}

// TestAgentConnClosed checks that ConnClosed reports false while the peer keeps
// the connection open and true once the peer closes it, without failing for an
// unknown id.
func TestAgentConnClosed(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("node: listening on a loopback port: %v", err)
	}
	defer func() { _ = listener.Close() }()

	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			accepted <- nil
			return
		}
		accepted <- conn
	}()

	tb := NewTB("conn-closed", t.TempDir())
	agent := NewAgent(tb, BaseEnv{Home: t.TempDir()}, "", t.TempDir())
	defer func() { _ = agent.Close() }()

	id, err := agent.OpenConn(listener.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("node: OpenConn: %v", err)
	}
	peer := <-accepted
	if peer == nil {
		t.Fatal("node: the listener accepted no connection")
	}
	defer func() { _ = peer.Close() }()

	if closed, err := agent.ConnClosed(id); err != nil || closed {
		t.Fatalf("node: ConnClosed on an open connection = %v, %v, want false", closed, err)
	}
	if err := peer.Close(); err != nil {
		t.Fatalf("node: closing the peer: %v", err)
	}
	deadline := time.Now().Add(eventTimeout)
	for {
		closed, err := agent.ConnClosed(id)
		if err != nil {
			t.Fatalf("node: ConnClosed: %v", err)
		}
		if closed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("node: ConnClosed stayed false after the peer closed the connection")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := agent.ConnClosed("missing"); err == nil {
		t.Fatal("node: ConnClosed accepted an unknown connection id")
	}
}

// TestListeningAddrs checks that ListeningAddrs lists a port this process
// holds and reports an error for a process that does not exist.
func TestListeningAddrs(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("node: ListeningAddrs is implemented on Linux only")
	}

	listener, err := HoldPort("127.0.0.1:0")
	if err != nil {
		t.Fatalf("node: HoldPort: %v", err)
	}
	defer func() { _ = listener.Close() }()
	want := listener.Addr().String()

	addrs, err := ListeningAddrs(os.Getpid())
	if err != nil {
		t.Fatalf("node: ListeningAddrs: %v", err)
	}
	if !slices.Contains(addrs, want) {
		t.Fatalf("node: listening addresses %v do not contain %s", addrs, want)
	}

	if _, err := ListeningAddrs(-1); err == nil {
		t.Fatal("node: ListeningAddrs(-1) returned no error")
	}
}
