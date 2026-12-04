package node

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/socktest"
)

// TestAgentProbesDialThroughProxy checks that the agent's probes go through the
// dial proxy: a refuse rule makes ProbeTCP report false and OpenConn fail while
// the target listener is up, the proxy records the attempts, and removing the
// rule lets both succeed.
func TestAgentProbesDialThroughProxy(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening on a loopback port: %v", err)
	}
	defer func() { _ = listener.Close() }()
	addr := listener.Addr().String()

	socket := socktest.Path(t, "dial.sock")
	proxy, err := StartDialProxy(socket)
	if err != nil {
		t.Fatalf("node: StartDialProxy: %v", err)
	}
	defer func() { _ = proxy.Close() }()

	tb := NewTB("proxydial", t.TempDir())
	agent := NewAgent(tb, BaseEnv{Home: t.TempDir(), Extra: map[string]string{DialProxyEnv: socket}}, "", t.TempDir())
	defer func() { _ = agent.Close() }()

	rule := proxy.AddRule(DialRule{Targets: []string{addr}, Action: "refuse"})
	if rule == "" {
		t.Fatal("node: AddRule refused the refuse action")
	}

	if agent.ProbeTCP(addr, 2*time.Second) {
		t.Fatal("node: ProbeTCP reached a target the proxy refuses")
	}
	if _, err := agent.OpenConn(addr, 2*time.Second); err == nil {
		t.Fatal("node: OpenConn succeeded on a target the proxy refuses")
	}

	conns := proxy.Conns(addr, true, true)
	if len(conns) < 2 {
		t.Fatalf("node: the proxy recorded %d attempts to %s, want the probe and OpenConn", len(conns), addr)
	}
	var sawRefused bool
	for _, conn := range conns {
		if conn.Origin != "agent" {
			t.Fatalf("node: recorded attempt origin = %q, want agent", conn.Origin)
		}
		if conn.Outcome == "refused" {
			sawRefused = true
		}
	}
	if !sawRefused {
		t.Fatalf("node: no recorded attempt to %s was refused: %+v", addr, conns)
	}

	proxy.RemoveRule(rule)
	if !agent.ProbeTCP(addr, 2*time.Second) {
		t.Fatal("node: ProbeTCP did not reach the target after the refuse rule was removed")
	}
	id, err := agent.OpenConn(addr, 2*time.Second)
	if err != nil {
		t.Fatalf("node: OpenConn after the refuse rule was removed: %v", err)
	}
	if id == "" {
		t.Fatal("node: OpenConn returned an empty identifier")
	}
}

// TestAgentProbesFailClosed checks that a dial proxy socket that does not answer
// makes the probes fail instead of dialing the reachable target directly.
func TestAgentProbesFailClosed(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening on a loopback port: %v", err)
	}
	defer func() { _ = listener.Close() }()
	addr := listener.Addr().String()

	socket := socktest.Path(t, "missing.sock")
	tb := NewTB("proxydial", t.TempDir())
	agent := NewAgent(tb, BaseEnv{Home: t.TempDir(), Extra: map[string]string{DialProxyEnv: socket}}, "", t.TempDir())
	defer func() { _ = agent.Close() }()

	if agent.ProbeTCP(addr, 2*time.Second) {
		t.Fatal("node: ProbeTCP dialed directly while the proxy was unreachable")
	}
	if _, err := agent.OpenConn(addr, 2*time.Second); err == nil {
		t.Fatal("node: OpenConn dialed directly while the proxy was unreachable")
	}
}

// TestHeldDialCancelsBothPaths checks that a held dial ends when the caller's
// context is canceled without a deadline, through both entry points that share
// the wire client: the agent's own a.dial and (*DialProxy).Dial. A hold rule
// answers nothing, so without cancellation each call would wait forever.
func TestHeldDialCancelsBothPaths(t *testing.T) {
	proxy := startProxy(t)
	addr := startEchoTarget(t)
	proxy.AddRule(DialRule{Targets: []string{addr}, Action: "hold"})

	tb := NewTB("proxydial-cancel", t.TempDir())
	agent := NewAgent(tb, BaseEnv{Home: t.TempDir(), Extra: map[string]string{DialProxyEnv: proxy.socket}}, "", t.TempDir())
	defer func() { _ = agent.Close() }()

	dials := []struct {
		name string
		dial func(ctx context.Context) (net.Conn, error)
	}{
		{"agent dial", func(ctx context.Context) (net.Conn, error) {
			return agent.dial(ctx, "tcp", addr)
		}},
		{"DialProxy.Dial", func(ctx context.Context) (net.Conn, error) {
			return proxy.Dial(ctx, "tcp", addr)
		}},
	}
	for _, tt := range dials {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			type result struct {
				conn net.Conn
				err  error
			}
			done := make(chan result, 1)
			go func() {
				conn, err := tt.dial(ctx)
				done <- result{conn: conn, err: err}
			}()

			// The proxy holds the dial, so it must still be waiting before the
			// context is canceled.
			select {
			case res := <-done:
				if res.conn != nil {
					_ = res.conn.Close()
				}
				t.Fatalf("the held dial returned before the context was canceled: %v", res.err)
			case <-time.After(150 * time.Millisecond):
			}

			cancel()
			select {
			case res := <-done:
				if res.conn != nil {
					_ = res.conn.Close()
					t.Fatal("the canceled dial returned a connection")
				}
				if !errors.Is(res.err, context.Canceled) {
					t.Fatalf("canceled dial error = %v, want context.Canceled", res.err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("the canceled dial did not return within 2s")
			}
		})
	}
}

// TestAgentProbesDialDirectlyWithoutProxy checks that an agent with no proxy
// named in its environment dials the target directly.
func TestAgentProbesDialDirectlyWithoutProxy(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening on a loopback port: %v", err)
	}
	defer func() { _ = listener.Close() }()
	addr := listener.Addr().String()

	tb := NewTB("proxydial", t.TempDir())
	agent := NewAgent(tb, BaseEnv{Home: t.TempDir()}, "", t.TempDir())
	defer func() { _ = agent.Close() }()

	if !agent.ProbeTCP(addr, 2*time.Second) {
		t.Fatal("node: ProbeTCP did not reach a direct target without a proxy")
	}
}
