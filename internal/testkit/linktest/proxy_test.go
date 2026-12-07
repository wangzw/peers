package linktest

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

func startEchoServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("linktest: echo listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				_, _ = io.Copy(conn, conn)
			}()
		}
	}()
	return ln.Addr().String()
}

// TestProxyForwardsPausesAndCaptures checks that the proxy forwards bytes,
// holds them while paused and captures what it forwards.
func TestProxyForwardsPausesAndCaptures(t *testing.T) {
	proxy := NewProxy(t, startEchoServer(t))
	conn, err := net.Dial("tcp", proxy.Addr())
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer func() { _ = conn.Close() }()
	proxy.WaitAccepted(t, 1)

	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatalf("write hello: %v", err)
	}
	got := make([]byte, len("hello"))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("read hello: %v", err)
	}
	if string(got) != "hello" {
		t.Fatalf("echoed %q, want %q", got, "hello")
	}
	waitUntil(t, "captured hello", proxy.changedCh, func() bool {
		return bytes.Contains(proxy.Captured(), []byte("hello"))
	})

	proxy.waitBuffered(t, func(n int) bool { return n == 0 })
	proxy.Pause()

	if _, err := conn.Write([]byte("x")); err != nil {
		t.Fatalf("write x: %v", err)
	}
	proxy.waitBuffered(t, func(n int) bool { return n > 0 })

	readc := make(chan []byte, 1)
	go func() {
		b := make([]byte, 1)
		n, err := conn.Read(b)
		if err != nil {
			return
		}
		readc <- b[:n]
	}()
	select {
	case b := <-readc:
		t.Fatalf("proxy forwarded %q before Resume", b)
	default:
	}

	proxy.Resume()
	select {
	case b := <-readc:
		if string(b) != "x" {
			t.Fatalf("forwarded %q after Resume, want %q", b, "x")
		}
	case <-time.After(eventTimeout):
		t.Fatal("timed out waiting for the paused byte")
	}
	waitUntil(t, "captured x", proxy.changedCh, func() bool {
		return bytes.Contains(proxy.Captured(), []byte("x"))
	})
}

// TestProxyRefuseEndsConnectionsAndKeepsTheAddressBound checks that a refusing
// proxy drops the connection it carries, closes every new one at once, and
// keeps its address bound.
func TestProxyRefuseEndsConnectionsAndKeepsTheAddressBound(t *testing.T) {
	proxy := NewProxy(t, startEchoServer(t))
	addr := proxy.Addr()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer func() { _ = conn.Close() }()
	proxy.WaitAccepted(t, 1)

	proxy.Refuse()

	_ = conn.SetReadDeadline(time.Now().Add(eventTimeout))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("the connection through the refused proxy is still open")
	}

	blocked, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial the refused proxy: %v", err)
	}
	defer func() { _ = blocked.Close() }()
	_ = blocked.SetReadDeadline(time.Now().Add(eventTimeout))
	if _, err := blocked.Read(make([]byte, 1)); err == nil {
		t.Fatal("a new connection through the refused proxy is still open")
	}

	if ln, err := net.Listen("tcp", addr); err == nil {
		_ = ln.Close()
		t.Fatalf("the refused proxy's address %s is free, want it bound", addr)
	}
}
