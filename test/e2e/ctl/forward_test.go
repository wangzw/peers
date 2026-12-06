package ctl_test

import (
	"context"
	"errors"
	"io"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
)

// forwardUpstream starts a loopback listener that accepts every connection on
// a channel the tests read from.
func forwardUpstream(t *testing.T) (net.Listener, <-chan net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening for the upstream: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	accepted := make(chan net.Conn, 4)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			accepted <- conn
		}
	}()
	return listener, accepted
}

func forwardAccept(t *testing.T, accepted <-chan net.Conn) net.Conn {
	t.Helper()
	select {
	case conn := <-accepted:
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the upstream to accept")
		return nil
	}
}

func forwardDial(t *testing.T, addr string) *net.TCPConn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dialing %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn.(*net.TCPConn)
}

func forwardRead(t *testing.T, conn net.Conn, want string) {
	t.Helper()
	got := make([]byte, len(want))
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("reading %q: %v", want, err)
	}
	if string(got) != want {
		t.Fatalf("read %q, want %q", got, want)
	}
}

func forwardReadReset(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err := conn.Read(make([]byte, 1))
	if n != 0 || !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("read = (%d, %v), want (0, ECONNRESET)", n, err)
	}
}

func waitForward(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// forwardFreeAddr returns a free 127.0.0.1 address: it binds port 0, records
// the address and closes the listener, so a forwarder can listen on it.
func forwardFreeAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("finding a free loopback port: %v", err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	return addr
}

// closeWithin runs close and fails the test when it does not return within a
// bound.
func closeWithin(t *testing.T, what string, close func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("closing %s: %v", what, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out closing %s", what)
	}
}

// forwardReadEnded checks that conn's read ends with EOF or ECONNRESET rather
// than a timeout.
func forwardReadEnded(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err := conn.Read(make([]byte, 1))
	if n != 0 || (!errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET)) {
		t.Fatalf("read = (%d, %v), want EOF or ECONNRESET", n, err)
	}
}

// TestCtlForward drives forwarders through the control protocol: start, byte
// counts, independence of two ids, duplicate and unknown ids, reset and stop.
func TestCtlForward(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()

	up1, accepted1 := forwardUpstream(t)
	listen := forwardFreeAddr(t)
	started, err := client.ForwardStart(ctx, ctl.ForwardStartRequest{
		ID:       "a",
		Listen:   listen,
		Upstream: up1.Addr().String(),
	})
	if err != nil {
		t.Fatalf("starting forwarder a: %v", err)
	}
	if started.Addr != listen {
		t.Fatalf("ForwardStart Addr = %q, want the requested %q", started.Addr, listen)
	}
	down1 := forwardDial(t, started.Addr)
	up1Conn := forwardAccept(t, accepted1)
	if _, err := down1.Write([]byte("hello")); err != nil {
		t.Fatalf("writing up: %v", err)
	}
	forwardRead(t, up1Conn, "hello")
	if _, err := up1Conn.Write([]byte("hi")); err != nil {
		t.Fatalf("writing down: %v", err)
	}
	forwardRead(t, down1, "hi")

	waitForward(t, "forwarder a to count its bytes", func() bool {
		conns, err := client.ForwardConns(ctx, ctl.ForwardConnsRequest{ID: "a"})
		if err != nil || len(conns.Conns) != 1 {
			return false
		}
		return conns.Conns[0].Up == int64(len("hello")) && conns.Conns[0].Down == int64(len("hi"))
	})
	connsA, err := client.ForwardConns(ctx, ctl.ForwardConnsRequest{ID: "a"})
	if err != nil {
		t.Fatalf("reading forwarder a's connections: %v", err)
	}
	rec := connsA.Conns[0]
	if rec.Remote != down1.LocalAddr().String() {
		t.Errorf("Remote = %q, want the downstream peer %q", rec.Remote, down1.LocalAddr())
	}
	if rec.UpstreamLocal != up1Conn.RemoteAddr().String() {
		t.Errorf("UpstreamLocal = %q, want the address the upstream saw as its peer %q", rec.UpstreamLocal, up1Conn.RemoteAddr())
	}
	if !rec.Open {
		t.Error("Open = false while both ends are open")
	}

	up2, accepted2 := forwardUpstream(t)
	started2, err := client.ForwardStart(ctx, ctl.ForwardStartRequest{
		ID:       "b",
		Listen:   "127.0.0.1:0",
		Upstream: up2.Addr().String(),
	})
	if err != nil {
		t.Fatalf("starting forwarder b: %v", err)
	}
	down2 := forwardDial(t, started2.Addr)
	up2Conn := forwardAccept(t, accepted2)
	if _, err := down2.Write([]byte("z")); err != nil {
		t.Fatalf("writing up: %v", err)
	}
	forwardRead(t, up2Conn, "z")
	waitForward(t, "forwarder b to count its byte", func() bool {
		conns, err := client.ForwardConns(ctx, ctl.ForwardConnsRequest{ID: "b"})
		return err == nil && len(conns.Conns) == 1 && conns.Conns[0].Up == 1
	})
	connsB, err := client.ForwardConns(ctx, ctl.ForwardConnsRequest{ID: "b"})
	if err != nil {
		t.Fatalf("reading forwarder b's connections: %v", err)
	}
	if len(connsB.Conns) != 1 {
		t.Fatalf("forwarder b has %d connections, want 1", len(connsB.Conns))
	}
	if recB := connsB.Conns[0]; recB.Remote != down2.LocalAddr().String() {
		t.Errorf("forwarder b's Remote = %q, want the downstream peer %q", recB.Remote, down2.LocalAddr())
	}

	if _, err := client.ForwardStart(ctx, ctl.ForwardStartRequest{
		ID:       "a",
		Listen:   "127.0.0.1:0",
		Upstream: up1.Addr().String(),
	}); err == nil {
		t.Fatal("starting forwarder a a second time succeeded")
	}
	if _, err := client.ForwardStart(ctx, ctl.ForwardStartRequest{
		ID:       "no-upstream",
		Listen:   "127.0.0.1:0",
		Upstream: "not-an-address",
	}); err == nil {
		t.Fatal("ForwardStart with an upstream that is not host:port succeeded")
	}
	if _, err := client.ForwardStart(ctx, ctl.ForwardStartRequest{
		ID:       "",
		Listen:   "127.0.0.1:0",
		Upstream: up1.Addr().String(),
	}); err == nil {
		t.Fatal("ForwardStart with an empty id succeeded")
	}
	if _, err := client.ForwardConns(ctx, ctl.ForwardConnsRequest{ID: "missing"}); err == nil {
		t.Fatal("ForwardConns on an unknown id succeeded")
	}
	if _, err := client.ForwardReset(ctx, ctl.ForwardResetRequest{ID: "missing"}); err == nil {
		t.Fatal("ForwardReset on an unknown id succeeded")
	}
	if err := client.ForwardStop(ctx, ctl.ForwardStopRequest{ID: "missing"}); err == nil {
		t.Fatal("ForwardStop on an unknown id succeeded")
	}

	reset, err := client.ForwardReset(ctx, ctl.ForwardResetRequest{ID: "a"})
	if err != nil {
		t.Fatalf("resetting forwarder a: %v", err)
	}
	if reset.Count != 1 {
		t.Fatalf("ForwardReset count = %d, want 1", reset.Count)
	}
	forwardReadReset(t, down1)
	forwardReadReset(t, up1Conn)

	if err := client.ForwardStop(ctx, ctl.ForwardStopRequest{ID: "b"}); err != nil {
		t.Fatalf("stopping forwarder b: %v", err)
	}
	forwardReadEnded(t, down2)
	if _, err := client.ForwardConns(ctx, ctl.ForwardConnsRequest{ID: "b"}); err == nil {
		t.Fatal("ForwardConns after ForwardStop succeeded")
	}
	if conn, err := net.Dial("tcp", started2.Addr); err == nil {
		_ = conn.Close()
		t.Fatal("dialing forwarder b after ForwardStop succeeded")
	}

}

// TestCtlForwardAgentClose checks that closing the agent ends a running
// forwarder.
func TestCtlForwardAgentClose(t *testing.T) {
	_, agent, client := newTestAgentWithNode(t)
	ctx := context.Background()

	upstream, accepted := forwardUpstream(t)
	started, err := client.ForwardStart(ctx, ctl.ForwardStartRequest{
		ID:       "c",
		Listen:   "127.0.0.1:0",
		Upstream: upstream.Addr().String(),
	})
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}
	down := forwardDial(t, started.Addr)
	up := forwardAccept(t, accepted)
	if _, err := down.Write([]byte("x")); err != nil {
		t.Fatalf("writing up: %v", err)
	}
	forwardRead(t, up, "x")

	closeWithin(t, "the agent", agent.Close)
	forwardReadEnded(t, down)
	if conn, err := net.Dial("tcp", started.Addr); err == nil {
		_ = conn.Close()
		t.Fatal("dialing the forwarder after Agent.Close succeeded")
	}
	if _, err := client.ForwardConns(ctx, ctl.ForwardConnsRequest{ID: "c"}); err == nil {
		t.Fatal("ForwardConns after Agent.Close succeeded")
	}
}
