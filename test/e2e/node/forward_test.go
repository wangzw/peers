package node

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// forwardTestUpstream starts a loopback listener and accepts every connection
// on a channel the tests read from.
func forwardTestUpstream(t *testing.T) (net.Listener, <-chan net.Conn) {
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

// forwardTestAccept returns the next upstream connection, failing the test
// when the upstream does not accept in time.
func forwardTestAccept(t *testing.T, accepted <-chan net.Conn) net.Conn {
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

func forwardTestDial(t *testing.T, addr string) *net.TCPConn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dialing %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn.(*net.TCPConn)
}

// forwardTestDialMayReset dials addr and separates the two legal results when
// the peer resets the connection as soon as it accepts it. The reset may reach
// the client before connect returns, in which case net.Dial itself fails with a
// reset error, or after it, in which case resetBeforeConnect is false and the
// caller reads the reset from the returned connection. Any other error is
// returned as is.
func forwardTestDialMayReset(t *testing.T, addr string) (*net.TCPConn, bool, error) {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err == nil {
		conn := c.(*net.TCPConn)
		t.Cleanup(func() { _ = conn.Close() })
		return conn, false, nil
	}
	if errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNABORTED) {
		return nil, true, nil
	}
	return nil, false, err
}

// forwardTestReset closes conn so its peer sees a reset rather than EOF.
func forwardTestReset(t *testing.T, conn net.Conn) {
	t.Helper()
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		t.Fatalf("connection %T is not a TCP connection", conn)
	}
	if err := tcp.SetLinger(0); err != nil {
		t.Fatalf("setting linger 0: %v", err)
	}
	_ = tcp.Close()
}

// forwardTestReadReset checks that a read on conn fails with ECONNRESET.
func forwardTestReadReset(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err := conn.Read(make([]byte, 1))
	if n != 0 || !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("read = (%d, %v), want (0, ECONNRESET)", n, err)
	}
}

// forwardTestWriteReset checks that a write on conn fails with EPIPE or
// ECONNRESET, retrying every millisecond for up to 5 seconds after the first
// write. Any other error fails the test at once.
func forwardTestWriteReset(t *testing.T, conn net.Conn) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		_ = conn.SetWriteDeadline(deadline)
		_, err := conn.Write([]byte("x"))
		if err != nil {
			if errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET) {
				return
			}
			t.Fatalf("write after ResetConns = %v, want EPIPE or ECONNRESET", err)
		}
		if !time.Now().Before(deadline) {
			t.Fatal("write after ResetConns did not fail within 5s, want EPIPE or ECONNRESET")
		}
		time.Sleep(time.Millisecond)
	}
}

// forwardTestCloseWithin runs close and fails the test when it does not return
// within ten seconds.
func forwardTestCloseWithin(t *testing.T, what string, close func() error) {
	t.Helper()
	forwardTestCloseWithinBound(t, what, 10*time.Second, close)
}

// forwardTestCloseWithinBound runs close and fails the test when it does not
// return within bound.
func forwardTestCloseWithinBound(t *testing.T, what string, bound time.Duration, close func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("closing %s: %v", what, err)
		}
	case <-time.After(bound):
		t.Fatalf("closing %s did not return within %s", what, bound)
	}
}

func forwardTestRead(t *testing.T, conn net.Conn, want string) {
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

// TestForwarderCopiesBytesAndRecords checks that bytes cross in both
// directions, that both are counted, and that the record reports the
// downstream peer and the upstream connection's local address.
func TestForwarderCopiesBytesAndRecords(t *testing.T) {
	upstream, accepted := forwardTestUpstream(t)
	f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()})
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}
	t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })

	down := forwardTestDial(t, f.Addr())
	up := forwardTestAccept(t, accepted)

	if _, err := down.Write([]byte("hello")); err != nil {
		t.Fatalf("writing up: %v", err)
	}
	forwardTestRead(t, up, "hello")
	if _, err := up.Write([]byte("hi")); err != nil {
		t.Fatalf("writing down: %v", err)
	}
	forwardTestRead(t, down, "hi")

	waitFor(t, "the counted bytes", func() bool {
		conns := f.Conns()
		return len(conns) == 1 && conns[0].Up == int64(len("hello")) && conns[0].Down == int64(len("hi"))
	})
	rec := f.Conns()[0]
	if rec.Remote != down.LocalAddr().String() {
		t.Errorf("Remote = %q, want the downstream peer %q", rec.Remote, down.LocalAddr())
	}
	if rec.UpstreamLocal != up.RemoteAddr().String() {
		t.Errorf("UpstreamLocal = %q, want the address the upstream saw as its peer %q", rec.UpstreamLocal, up.RemoteAddr())
	}
	if !rec.Open {
		t.Error("Open = false while both ends are open")
	}
	if rec.Accepted.IsZero() {
		t.Error("Accepted is zero")
	}
}

// TestForwarderOpenTurnsFalseAfterClose checks that a connection is no longer
// open once either side closes it.
func TestForwarderOpenTurnsFalseAfterClose(t *testing.T) {
	upstream, accepted := forwardTestUpstream(t)
	f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()})
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}
	t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })

	down := forwardTestDial(t, f.Addr())
	_ = forwardTestAccept(t, accepted)
	_ = down.Close()
	waitFor(t, "the downstream close to show", func() bool {
		conns := f.Conns()
		return len(conns) == 1 && !conns[0].Open
	})

	down2 := forwardTestDial(t, f.Addr())
	up2 := forwardTestAccept(t, accepted)
	_ = down2 // kept open so only the upstream side closes
	_ = up2.Close()
	waitFor(t, "the upstream close to show", func() bool {
		conns := f.Conns()
		return len(conns) == 2 && !conns[1].Open
	})
}

// TestForwarderPassesHalfCloseOn checks that a downstream half-close reaches
// the upstream as EOF while the upstream can still write back.
func TestForwarderPassesHalfCloseOn(t *testing.T) {
	upstream, accepted := forwardTestUpstream(t)
	f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()})
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}
	t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })

	down := forwardTestDial(t, f.Addr())
	up := forwardTestAccept(t, accepted)

	if _, err := down.Write([]byte("ping")); err != nil {
		t.Fatalf("writing up: %v", err)
	}
	forwardTestRead(t, up, "ping")

	if err := down.CloseWrite(); err != nil {
		t.Fatalf("half-closing the downstream: %v", err)
	}
	_ = up.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := up.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("upstream read after the half-close = (%d, %v), want (0, EOF)", n, err)
	}

	if _, err := up.Write([]byte("pong")); err != nil {
		t.Fatalf("writing back after the half-close: %v", err)
	}
	forwardTestRead(t, down, "pong")
}

// TestForwarderPassesOnResets checks that a reset from either side reaches the
// other side as a reset.
func TestForwarderPassesOnResets(t *testing.T) {
	for _, tc := range []struct {
		name      string
		resetDown bool
	}{
		{name: "downstream resets upstream", resetDown: true},
		{name: "upstream resets downstream", resetDown: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream, accepted := forwardTestUpstream(t)
			f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()})
			if err != nil {
				t.Fatalf("starting the forwarder: %v", err)
			}
			t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })

			down := forwardTestDial(t, f.Addr())
			up := forwardTestAccept(t, accepted)

			if tc.resetDown {
				forwardTestReset(t, down)
				forwardTestReadReset(t, up)
				return
			}
			forwardTestReset(t, up)
			forwardTestReadReset(t, down)
		})
	}
}

// TestForwarderResetConns checks that ResetConns resets every open connection
// on both sides, reports how many and leaves the forwarder accepting.
func TestForwarderResetConns(t *testing.T) {
	upstream, accepted := forwardTestUpstream(t)
	f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()})
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}
	t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })

	down1 := forwardTestDial(t, f.Addr())
	up1 := forwardTestAccept(t, accepted)
	down2 := forwardTestDial(t, f.Addr())
	up2 := forwardTestAccept(t, accepted)
	for _, pair := range [][2]net.Conn{{down1, up1}, {down2, up2}} {
		if _, err := pair[0].Write([]byte("x")); err != nil {
			t.Fatalf("writing up: %v", err)
		}
		forwardTestRead(t, pair[1], "x")
	}
	waitFor(t, "both connections to count their bytes", func() bool {
		conns := f.Conns()
		return len(conns) == 2 && conns[0].Up == 1 && conns[1].Up == 1
	})

	if got := f.ResetConns(); got != 2 {
		t.Fatalf("ResetConns() = %d, want 2", got)
	}
	for _, conn := range []net.Conn{down1, down2, up1, up2} {
		forwardTestReadReset(t, conn)
	}
	waitFor(t, "the reset connections to close", func() bool {
		for _, rec := range f.Conns() {
			if rec.Open {
				return false
			}
		}
		return true
	})

	down3 := forwardTestDial(t, f.Addr())
	up3 := forwardTestAccept(t, accepted)
	if _, err := down3.Write([]byte("after")); err != nil {
		t.Fatalf("writing after ResetConns: %v", err)
	}
	forwardTestRead(t, up3, "after")
}

// TestForwarderResetConnsHalfClosed checks that ResetConns also resets a
// connection one side has half-closed while the other direction still runs.
func TestForwarderResetConnsHalfClosed(t *testing.T) {
	upstream, accepted := forwardTestUpstream(t)
	f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()})
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}
	t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })

	down := forwardTestDial(t, f.Addr())
	up := forwardTestAccept(t, accepted)
	if _, err := down.Write([]byte("x")); err != nil {
		t.Fatalf("writing up: %v", err)
	}
	forwardTestRead(t, up, "x")

	if err := down.CloseWrite(); err != nil {
		t.Fatalf("half-closing the downstream: %v", err)
	}
	// Read the half-close's EOF first, so the FIN has reached the upstream
	// before ResetConns runs and the two cannot race.
	_ = up.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := up.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("upstream read after the half-close = (%d, %v), want (0, EOF)", n, err)
	}
	if got := f.ResetConns(); got != 1 {
		t.Fatalf("ResetConns() after a half-close = %d, want 1", got)
	}
	// The downstream never received a FIN, so its read reports the reset; the
	// upstream already read its EOF, so the reset shows on a later write.
	forwardTestReadReset(t, down)
	forwardTestWriteReset(t, up)
}

// TestForwarderResetConnsAfterOneClose checks that a connection one side closed
// is reset once while the other direction is still running, and not again once
// both directions have ended.
func TestForwarderResetConnsAfterOneClose(t *testing.T) {
	upstream, accepted := forwardTestUpstream(t)
	f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()})
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}
	t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })

	down := forwardTestDial(t, f.Addr())
	up := forwardTestAccept(t, accepted)
	if _, err := down.Write([]byte("x")); err != nil {
		t.Fatalf("writing up: %v", err)
	}
	forwardTestRead(t, up, "x")

	_ = down.Close()
	waitFor(t, "the closed connection to stop being open", func() bool {
		conns := f.Conns()
		return len(conns) == 1 && !conns[0].Open
	})
	if got := f.ResetConns(); got != 1 {
		t.Fatalf("ResetConns() after one side closed = %d, want 1", got)
	}
	waitFor(t, "both directions to end", func() bool { return f.ResetConns() == 0 })
	if got := f.ResetConns(); got != 0 {
		t.Fatalf("ResetConns() after both directions ended = %d, want 0", got)
	}
}

// TestForwarderPassesUpstreamHalfClose checks that an upstream half-close
// reaches the downstream as EOF while the downstream can still write back.
func TestForwarderPassesUpstreamHalfClose(t *testing.T) {
	upstream, accepted := forwardTestUpstream(t)
	f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()})
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}
	t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })

	down := forwardTestDial(t, f.Addr())
	up := forwardTestAccept(t, accepted)
	if _, err := up.Write([]byte("hello")); err != nil {
		t.Fatalf("writing down: %v", err)
	}
	forwardTestRead(t, down, "hello")

	if err := up.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatalf("half-closing the upstream: %v", err)
	}
	_ = down.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := down.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("downstream read after the upstream half-close = (%d, %v), want (0, EOF)", n, err)
	}

	if _, err := down.Write([]byte("pong")); err != nil {
		t.Fatalf("writing after the upstream half-close: %v", err)
	}
	forwardTestRead(t, up, "pong")
}

// TestForwarderUpstreamRefused checks that a refused upstream reaches the
// downstream as a reset, either while the client is still connecting or on its
// first read, and leaves a closed record.
func TestForwarderUpstreamRefused(t *testing.T) {
	// Port 1 is reserved and never handed out as an ephemeral port, so the
	// refusal is deterministic and the forwarder's own listener cannot be
	// assigned the port the test just closed.
	const refused = "127.0.0.1:1"

	f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: refused})
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}
	t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })

	down, resetBeforeConnect, err := forwardTestDialMayReset(t, f.Addr())
	if err != nil {
		t.Fatalf("dialing the forwarder: %v", err)
	}
	if !resetBeforeConnect {
		forwardTestReadReset(t, down)
	}

	waitFor(t, "the closed record", func() bool {
		conns := f.Conns()
		return len(conns) == 1 && !conns[0].Open
	})
	rec := f.Conns()[0]
	if rec.UpstreamLocal != "" {
		t.Errorf("UpstreamLocal = %q, want empty for a refused upstream", rec.UpstreamLocal)
	}
	if rec.Up != 0 || rec.Down != 0 {
		t.Errorf("Up, Down = %d, %d, want 0, 0", rec.Up, rec.Down)
	}
}

// TestForwarderClose checks that Close stops accepting and ends an open
// connection.
func TestForwarderClose(t *testing.T) {
	upstream, accepted := forwardTestUpstream(t)
	f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()})
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}

	down := forwardTestDial(t, f.Addr())
	_ = forwardTestAccept(t, accepted)
	if _, err := down.Write([]byte("x")); err != nil {
		t.Fatalf("writing up: %v", err)
	}
	waitFor(t, "the accepted connection to be open", func() bool {
		conns := f.Conns()
		return len(conns) == 1 && conns[0].Open
	})

	addr := f.Addr()
	forwardTestCloseWithin(t, "the forwarder", f.Close)
	forwardTestCloseWithin(t, "the forwarder a second time", f.Close)

	_ = down.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := down.Read(make([]byte, 1)); n != 0 || (!errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET)) {
		t.Fatalf("read after Close = (%d, %v), want EOF or ECONNRESET", n, err)
	}
	if conn, err := net.Dial("tcp", addr); err == nil {
		_ = conn.Close()
		t.Fatal("dialing the forwarder after Close succeeded")
	}
	if conns := f.Conns(); len(conns) != 1 || conns[0].Open {
		t.Fatalf("Conns after Close = %+v, want one closed record", conns)
	}
}

// TestStartForwarderValidatesUpstream checks that an upstream without a port is
// refused before the forwarder listens.
func TestStartForwarderValidatesUpstream(t *testing.T) {
	f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: "not-an-address"})
	if err == nil {
		_ = f.Close()
		t.Fatal("StartForwarder accepted an upstream that is not a host:port")
	}
}

// TestForwarderDialingReset checks that a connection still dialing reports
// Open, is marked once by ResetConns, and is reset as soon as its dial
// finishes.
func TestForwarderDialingReset(t *testing.T) {
	upstream, accepted := forwardTestUpstream(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		var d net.Dialer
		return d.DialContext(ctx, network, addr)
	}
	f, err := startForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()}, dial, nil)
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}
	t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })

	down := forwardTestDial(t, f.Addr())
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the forwarder to start dialing the upstream")
	}
	waitFor(t, "the dialing record to report open", func() bool {
		conns := f.Conns()
		return len(conns) == 1 && conns[0].Open && conns[0].UpstreamLocal == ""
	})
	if got := f.ResetConns(); got != 1 {
		t.Fatalf("ResetConns() while dialing = %d, want 1", got)
	}
	if got := f.ResetConns(); got != 0 {
		t.Fatalf("ResetConns() a second time while dialing = %d, want 0", got)
	}

	close(release)
	up := forwardTestAccept(t, accepted)
	forwardTestReadReset(t, down)
	forwardTestReadReset(t, up)
	waitFor(t, "the reset record to close", func() bool {
		conns := f.Conns()
		return len(conns) == 1 && !conns[0].Open
	})
}

// TestForwarderCloseCancelsDial checks that Close cancels a dial still in
// progress instead of waiting for the dial timeout.
func TestForwarderCloseCancelsDial(t *testing.T) {
	entered := make(chan struct{})
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		close(entered)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	f, err := startForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: "127.0.0.1:1"}, dial, nil)
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}
	t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })
	_ = forwardTestDial(t, f.Addr())
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the forwarder to start dialing the upstream")
	}

	forwardTestCloseWithinBound(t, "the forwarder", time.Second, f.Close)
	if conns := f.Conns(); len(conns) != 1 || conns[0].Open {
		t.Fatalf("Conns after Close = %+v, want one closed record", conns)
	}
}

// forwardTestTemporaryError is a net.Error an accept hook returns to stand in
// for a transient failure such as EMFILE.
type forwardTestTemporaryError struct{}

func (forwardTestTemporaryError) Error() string   { return "temporary accept failure" }
func (forwardTestTemporaryError) Timeout() bool   { return false }
func (forwardTestTemporaryError) Temporary() bool { return true }

// TestForwarderAcceptRetries checks that a transient accept error backs off and
// the forwarder keeps accepting, and that Close still ends the loop during its
// backoff.
func TestForwarderAcceptRetries(t *testing.T) {
	upstream, accepted := forwardTestUpstream(t)
	var calls atomic.Int32
	accept := func(l net.Listener) (net.Conn, error) {
		if calls.Add(1) <= 2 {
			return nil, forwardTestTemporaryError{}
		}
		return l.Accept()
	}
	f, err := startForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()}, nil, accept)
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}
	t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })

	down := forwardTestDial(t, f.Addr())
	up := forwardTestAccept(t, accepted)
	if _, err := down.Write([]byte("hello")); err != nil {
		t.Fatalf("writing up: %v", err)
	}
	forwardTestRead(t, up, "hello")
	if got := calls.Load(); got < 3 {
		t.Fatalf("accept called %d times, want at least 3", got)
	}

	forwardTestCloseWithin(t, "the forwarder", f.Close)
}

// TestForwarderAcceptLoopExitsOnClosed checks that an accept returning
// net.ErrClosed ends the accept loop. Close closes f.done before the listener,
// so closing the forwarder cannot tell this path from the backoff select; the
// accept hook here returns net.ErrClosed directly while f.done stays open.
func TestForwarderAcceptLoopExitsOnClosed(t *testing.T) {
	upstream, _ := forwardTestUpstream(t)
	accept := func(net.Listener) (net.Conn, error) { return nil, net.ErrClosed }
	f, err := startForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()}, nil, accept)
	if err != nil {
		t.Fatalf("starting the forwarder: %v", err)
	}
	t.Cleanup(func() { forwardTestCloseWithin(t, "the forwarder", f.Close) })

	exited := make(chan struct{})
	go func() {
		f.wg.Wait()
		close(exited)
	}()
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the accept loop to exit on net.ErrClosed")
	}
}
