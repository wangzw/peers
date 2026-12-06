package harness

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// newForwardCluster returns a cluster whose only node, "router", is a real
// node agent served by the control protocol on a unix socket, together with the
// listener carrying that protocol.
func newForwardCluster(t *testing.T) (*Cluster, net.Listener) {
	t.Helper()
	dir := t.TempDir()
	agent := node.NewAgent(node.NewTB("harness-forward", t.TempDir()), node.BaseEnv{Home: t.TempDir(), Path: os.Getenv("PATH")}, os.Args[0], dir)
	t.Cleanup(func() { forwardHarnessCloseWithin(t, "the agent", agent.Close) })

	socket := filepath.Join(newSocketTempDir(t, "ctl.sock"), "ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	server := &http.Server{Handler: ctl.NewHandler(agent)}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	client := ctl.Dial(socket)
	t.Cleanup(client.Close)
	return &Cluster{
		t:       t,
		project: "harness-forward",
		clients: map[string]*ctl.Client{"router": client},
	}, listener
}

// forwardHarnessUpstream starts a loopback listener that accepts every
// connection on a channel the tests read from.
func forwardHarnessUpstream(t *testing.T) (net.Listener, <-chan net.Conn) {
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

func forwardHarnessAccept(t *testing.T, accepted <-chan net.Conn) net.Conn {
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

func forwardHarnessDial(t *testing.T, addr string) *net.TCPConn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dialing %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn.(*net.TCPConn)
}

func forwardHarnessRead(t *testing.T, conn net.Conn, want string) {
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

func forwardHarnessReadReset(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err := conn.Read(make([]byte, 1))
	if n != 0 || !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("read = (%d, %v), want (0, ECONNRESET)", n, err)
	}
}

func waitForwardHarness(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// forwardHarnessCheckBoundAddr fails the test unless addr is a bound 127.0.0.1
// address with a non-zero port.
func forwardHarnessCheckBoundAddr(t *testing.T, addr string) {
	t.Helper()
	hostPart, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("splitting the bound address %q: %v", addr, err)
	}
	if hostPart != "127.0.0.1" {
		t.Errorf("the bound address host is %q, want 127.0.0.1", hostPart)
	}
	if number, err := strconv.Atoi(port); err != nil || number == 0 {
		t.Errorf("the bound address port is %q, want a non-zero number", port)
	}
}

// forwardHarnessCloseWithin runs close and fails the test when it does not
// return within a bound.
func forwardHarnessCloseWithin(t *testing.T, what string, close func() error) {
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

// TestForwardHarness drives a forwarder through the harness: start, lookup,
// byte counts, reset, stop and the cleanup that stops a forwarder when its test
// ends.
func TestForwardHarness(t *testing.T) {
	c, _ := newForwardCluster(t)
	upstream, accepted := forwardHarnessUpstream(t)

	f := c.StartForward(t, "router", "fwd", ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()})
	forwardHarnessCheckBoundAddr(t, f.Addr())
	if got := c.Forward("router", "fwd"); got != f {
		t.Fatalf("Forward returned a different handle %p, want %p", got, f)
	}

	down := forwardHarnessDial(t, f.Addr())
	up := forwardHarnessAccept(t, accepted)
	if _, err := down.Write([]byte("hello")); err != nil {
		t.Fatalf("writing up: %v", err)
	}
	forwardHarnessRead(t, up, "hello")
	if _, err := up.Write([]byte("hi")); err != nil {
		t.Fatalf("writing down: %v", err)
	}
	forwardHarnessRead(t, down, "hi")

	waitForwardHarness(t, "the forwarder to count its bytes", func() bool {
		conns := f.Conns(t)
		return len(conns) == 1 && conns[0].Up == int64(len("hello")) && conns[0].Down == int64(len("hi"))
	})
	conns := f.Conns(t)
	if conns[0].Remote != down.LocalAddr().String() {
		t.Errorf("Remote = %q, want the downstream peer %q", conns[0].Remote, down.LocalAddr())
	}
	if conns[0].UpstreamLocal != up.RemoteAddr().String() {
		t.Errorf("UpstreamLocal = %q, want the address the upstream saw as its peer %q", conns[0].UpstreamLocal, up.RemoteAddr())
	}
	if !conns[0].Open {
		t.Error("Open = false while both ends are open")
	}

	if got := f.Reset(t); got != 1 {
		t.Fatalf("Reset() = %d, want 1", got)
	}
	forwardHarnessReadReset(t, down)
	forwardHarnessReadReset(t, up)

	f.Stop(t)
	f.Stop(t)

	upstream2, _ := forwardHarnessUpstream(t)
	t.Run("cleanup stops the forwarder", func(t *testing.T) {
		c.StartForward(t, "router", "gone", ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream2.Addr().String()})
	})
	if _, err := c.control("router").ForwardConns(context.Background(), ctl.ForwardConnsRequest{ID: "gone"}); err == nil {
		t.Fatal("the forwarder still answers after its test's cleanup")
	}
}

// TestForwardStopAfterDownSkipsTheControlCall checks that a forwarder's Stop
// makes no control call once Down has begun: the node agent went down with the
// project, so a Stop that still called ForwardStop would fail here.
func TestForwardStopAfterDownSkipsTheControlCall(t *testing.T) {
	c, listener := newForwardCluster(t)
	installFakeDocker(t)
	upstream, _ := forwardHarnessUpstream(t)
	f := c.StartForward(t, "router", "fwd", ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()})

	c.Down()

	// Down tore the project down, so its agent is gone: closing the listener and
	// the client's idle connections makes every later control call fail.
	if err := listener.Close(); err != nil {
		t.Fatalf("closing the agent listener: %v", err)
	}
	client := c.control("router")
	client.Close()
	if _, err := client.ForwardConns(context.Background(), ctl.ForwardConnsRequest{ID: "fwd"}); err == nil {
		t.Fatal("the control protocol still answers after the agent went away")
	}

	f.Stop(t)
}

// TestForwardLookupUnknownIDFails checks that Forward fails the test when no
// forwarder was started under the id. It runs the lookup in a child test
// process, because a fatal failure ends the test that calls it.
func TestForwardLookupUnknownIDFails(t *testing.T) {
	if os.Getenv("E2E_FORWARD_LOOKUP_HELPER") == "1" {
		c := &Cluster{t: t, project: "harness-forward"}
		c.Forward("router", "missing")
		t.Fatal("Forward returned a handle for an id that was never started")
		return
	}

	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	cmd := exec.Command(executable, "-test.run=^TestForwardLookupUnknownIDFails$")
	cmd.Env = append(os.Environ(), "E2E_FORWARD_LOOKUP_HELPER=1")
	output, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("the child test process did not fail: %s", output)
	}
	if !strings.Contains(string(output), `no forwarder "missing" on node "router"`) {
		t.Fatalf("child output = %q, want the missing-forwarder message", output)
	}
}

// TestForwardLookupAfterStopFails checks that Stop removes the forwarder from
// the cluster, so a later lookup fails the test. It runs the lookup in a child
// test process, because a fatal failure ends the test that calls it.
func TestForwardLookupAfterStopFails(t *testing.T) {
	if os.Getenv("E2E_FORWARD_STOPPED_HELPER") == "1" {
		c, _ := newForwardCluster(t)
		upstream, _ := forwardHarnessUpstream(t)
		f := c.StartForward(t, "router", "fwd", ForwardSpec{Listen: "127.0.0.1:0", Upstream: upstream.Addr().String()})
		f.Stop(t)
		c.Forward("router", "fwd")
		t.Fatal("Forward returned a handle after Stop")
		return
	}

	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	cmd := exec.Command(executable, "-test.run=^TestForwardLookupAfterStopFails$")
	cmd.Env = append(os.Environ(), "E2E_FORWARD_STOPPED_HELPER=1")
	output, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("the child test process did not fail: %s", output)
	}
	if !strings.Contains(string(output), `no forwarder "fwd" on node "router"`) {
		t.Fatalf("child output = %q, want the missing-forwarder message", output)
	}
}

// TestClusterConnClosed checks that ConnClosed reports false while the peer
// keeps the connection OpenConn made open and true once the peer closes it.
func TestClusterConnClosed(t *testing.T) {
	c, _ := newForwardCluster(t)
	upstream, accepted := forwardHarnessUpstream(t)

	id := c.OpenConn(t, "router", upstream.Addr().String())
	peer := <-accepted
	if peer == nil {
		t.Fatal("the upstream accepted no connection")
	}
	defer func() { _ = peer.Close() }()

	if c.ConnClosed(t, "router", id) {
		t.Fatal("ConnClosed reported an open connection as closed")
	}
	if err := peer.Close(); err != nil {
		t.Fatalf("closing the upstream peer: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !c.ConnClosed(t, "router", id) {
		if time.Now().After(deadline) {
			t.Fatal("ConnClosed stayed false after the peer closed the connection")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
