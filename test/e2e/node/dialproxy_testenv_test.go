//go:build peers_testenv

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/netdial"
)

const (
	contractChildEnv   = "PEERS_NODE_CONTRACT_CHILD"
	contractCaseEnv    = "PEERS_NODE_CONTRACT_CASE"
	contractAddrEnv    = "PEERS_NODE_CONTRACT_ADDR"
	contractNetworkEnv = "PEERS_NODE_CONTRACT_NETWORK"
	contractPurposeEnv = "PEERS_NODE_CONTRACT_PURPOSE"
)

// TestDialProxyContract drives internal/netdial.DialContext against a real
// DialProxy and checks every reply the wire protocol defines: OK with the
// upstream addresses and bytes both ways, refused as ECONNREFUSED, a held dial
// ending at the context deadline, unreachable, and lookup.
//
// ERR timeout is not covered: the proxy answers it only when its own upstream
// dial times out, which a test cannot trigger without changing the network
// configuration.
//
// The test checks that each attempt is recorded as a product dial from the
// child's pid, and, for OK, that the connection reports the local address the
// proxy recorded for the upstream.
//
// The hook reads PEERS_TEST_DIAL_PROXY when the process starts, before a test
// body can set it, and the test build does not set it, so the netdial side runs
// in a child of this binary with the variable set. The proxy keeps running in
// the parent, which is what makes the dial cross a process boundary as a
// product dial would.
func TestDialProxyContract(t *testing.T) {
	if os.Getenv(contractChildEnv) == "1" {
		runDialProxyContractChild(t)
		return
	}

	p := startProxy(t)
	p.Record("", 0)

	tests := []struct {
		name    string
		network string
		purpose string
		target  func(t *testing.T) string
		setup   func(t *testing.T, p *DialProxy, addr string)
		outcome string
		closed  bool
	}{
		{
			name:    "ok",
			target:  startEchoTarget,
			outcome: "connected",
			closed:  true,
		},
		{
			name:   "refused",
			target: startEchoTarget,
			setup: func(t *testing.T, p *DialProxy, addr string) {
				id := p.AddRule(DialRule{Targets: []string{addr}, Action: "refuse"})
				t.Cleanup(func() { p.RemoveRule(id) })
			},
			outcome: "refused",
			closed:  true,
		},
		{
			name:   "hold",
			target: startEchoTarget,
			setup: func(t *testing.T, p *DialProxy, addr string) {
				id := p.AddRule(DialRule{Targets: []string{addr}, Action: "hold"})
				t.Cleanup(func() { p.RemoveRule(id) })
			},
			// A held dial the client abandons ends with no outcome.
			outcome: "",
			closed:  true,
		},
		{
			// An out-of-range port makes the proxy's upstream dial fail with
			// an error that is neither refused, unreachable by errno nor a
			// timeout, which the proxy's classification reports as unreachable.
			name:    "unreachable",
			target:  func(t *testing.T) string { return "127.0.0.1:99999" },
			outcome: "unreachable",
			closed:  true,
		},
		{
			// An IPv4 literal on tcp6 makes the proxy answer lookup without
			// consulting the resolver.
			name:    "lookup family",
			network: "tcp6",
			target:  func(t *testing.T) string { return "127.0.0.1:1" },
			outcome: "lookup",
			closed:  true,
		},
		{
			// .invalid never resolves, which also answers lookup.
			name:    "lookup name",
			target:  func(t *testing.T) string { return "no-such-host.invalid:80" },
			outcome: "lookup",
			closed:  true,
		},
		{
			// A rule naming a purpose refuses a dial carrying it; the same
			// target dialed without a purpose still connects.
			name:    "purpose",
			purpose: "relay-stream",
			target:  startEchoTarget,
			setup: func(t *testing.T, p *DialProxy, addr string) {
				id := p.AddRule(DialRule{Targets: []string{addr}, Action: "refuse", Purpose: "relay-stream"})
				t.Cleanup(func() { p.RemoveRule(id) })
			},
			outcome: "refused",
			closed:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			network := tt.network
			if network == "" {
				network = "tcp"
			}
			addr := tt.target(t)
			if tt.setup != nil {
				tt.setup(t, p, addr)
			}
			pid, local := runContractChild(t, p.socket, tt.name, network, addr, tt.purpose)
			waitConns(t, p, addr, true, false, func(cs []DialConn) bool {
				for _, c := range cs {
					if c.Origin != "product" || c.PID != pid {
						continue
					}
					if c.Outcome != tt.outcome || (tt.closed && c.State != "closed") {
						continue
					}
					if c.Purpose != tt.purpose {
						continue
					}
					if local != "" && c.Local != local {
						continue
					}
					return true
				}
				return false
			})
			if tt.purpose != "" {
				// The same target dialed without a purpose still connects.
				pid, _ := runContractChild(t, p.socket, "connect", network, addr, "")
				waitConns(t, p, addr, true, false, func(cs []DialConn) bool {
					for _, c := range cs {
						if c.Origin == "product" && c.PID == pid && c.Outcome == "connected" && c.Purpose == "" {
							return true
						}
					}
					return false
				})
			}
		})
	}
}

// runContractChild runs this test binary as the netdial side with the proxy's
// socket and the case in its environment, and returns the child's pid and, for
// the OK case, the local address it reported. It fails on a child that does not
// pass.
func runContractChild(t *testing.T, socket, name, network, addr, purpose string) (pid int, local string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDialProxyContract$", "-test.v")
	cmd.Env = contractChildEnvOf(
		contractChildEnv+"=1",
		contractCaseEnv+"="+name,
		contractNetworkEnv+"="+network,
		contractAddrEnv+"="+addr,
		contractPurposeEnv+"="+purpose,
		DialProxyEnv+"="+socket,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("contract child %q failed: %v\n%s", name, err, out)
	}
	if !strings.Contains(string(out), "--- PASS: TestDialProxyContract") {
		t.Fatalf("contract child %q did not run the test:\n%s", name, out)
	}
	pidText := contractField(out, "pid")
	if pidText == "" {
		t.Fatalf("contract child %q did not report its pid:\n%s", name, out)
	}
	pid, err = strconv.Atoi(pidText)
	if err != nil {
		t.Fatalf("contract child %q reported pid %q: %v", name, pidText, err)
	}
	if name == "ok" {
		local = contractField(out, "local")
		if local == "" {
			t.Fatalf("contract child %q did not report its local address:\n%s", name, out)
		}
	}
	return pid, local
}

// contractField returns the value of the first key=value line the child wrote.
func contractField(out []byte, key string) string {
	prefix := key + "="
	for _, line := range strings.Split(string(out), "\n") {
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), prefix); ok {
			return value
		}
	}
	return ""
}

// runDialProxyContractChild runs one case of the contract in a child process,
// where netdial's init has installed the hook from PEERS_TEST_DIAL_PROXY.
func runDialProxyContractChild(t *testing.T) {
	name := os.Getenv(contractCaseEnv)
	network := os.Getenv(contractNetworkEnv)
	if network == "" {
		network = "tcp"
	}
	addr := os.Getenv(contractAddrEnv)
	purpose := netdial.Purpose(os.Getenv(contractPurposeEnv))
	withPurpose := func(ctx context.Context) context.Context {
		if purpose == "" {
			return ctx
		}
		return netdial.WithPurpose(ctx, purpose)
	}
	switch name {
	case "ok":
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		conn, err := netdial.DialContext(withPurpose(ctx), network, addr)
		if err != nil {
			t.Fatalf("DialContext through the proxy: %v", err)
		}
		defer func() { _ = conn.Close() }()

		local, ok := conn.LocalAddr().(*net.TCPAddr)
		if !ok {
			t.Fatalf("LocalAddr() = %T, want *net.TCPAddr", conn.LocalAddr())
		}
		if local.Port == 0 {
			t.Fatalf("LocalAddr().Port = 0, want the proxy's upstream port")
		}
		remote, ok := conn.RemoteAddr().(*net.TCPAddr)
		if !ok {
			t.Fatalf("RemoteAddr() = %T, want *net.TCPAddr", conn.RemoteAddr())
		}
		if got := remote.String(); got != addr {
			t.Fatalf("RemoteAddr() = %q, want %q", got, addr)
		}

		msg := []byte("contract through the proxy")
		if _, err := conn.Write(msg); err != nil {
			t.Fatalf("writing through the proxy: %v", err)
		}
		got := make([]byte, len(msg))
		if _, err := io.ReadFull(conn, got); err != nil {
			t.Fatalf("reading the echoed bytes: %v", err)
		}
		if !bytes.Equal(got, msg) {
			t.Fatalf("echoed bytes = %q, want %q", got, msg)
		}
		if _, err := fmt.Fprintf(os.Stdout, "local=%s\n", local.String()); err != nil {
			t.Fatalf("reporting the local address: %v", err)
		}
	case "refused":
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := netdial.DialContext(withPurpose(ctx), network, addr)
		if err == nil {
			t.Fatal("a refused dial returned no error")
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("error %v is not ECONNREFUSED", err)
		}
		var opErr *net.OpError
		if !errors.As(err, &opErr) {
			t.Fatalf("error %v is not a *net.OpError", err)
		}
	case "hold":
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, err := netdial.DialContext(withPurpose(ctx), network, addr)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("held dial error = %v, want context.DeadlineExceeded", err)
		}
	case "unreachable":
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := netdial.DialContext(withPurpose(ctx), network, addr)
		if err == nil {
			t.Fatal("an unreachable dial returned no error")
		}
		if !errors.Is(err, syscall.EHOSTUNREACH) {
			t.Fatalf("error %v is not EHOSTUNREACH", err)
		}
		var opErr *net.OpError
		if !errors.As(err, &opErr) {
			t.Fatalf("error %v is not a *net.OpError", err)
		}
	case "lookup family", "lookup name":
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := netdial.DialContext(withPurpose(ctx), network, addr)
		if err == nil {
			t.Fatal("a lookup-failing dial returned no error")
		}
		var opErr *net.OpError
		if !errors.As(err, &opErr) {
			t.Fatalf("error %v is not a *net.OpError", err)
		}
		var dnsErr *net.DNSError
		if !errors.As(err, &dnsErr) {
			t.Fatalf("error %v does not wrap a *net.DNSError", err)
		}
		if !dnsErr.IsNotFound {
			t.Fatal("DNSError.IsNotFound = false, want true")
		}
	case "purpose":
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := netdial.DialContext(withPurpose(ctx), network, addr)
		if err == nil {
			t.Fatal("a refused dial returned no error")
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("error %v is not ECONNREFUSED", err)
		}
	case "connect":
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		conn, err := netdial.DialContext(withPurpose(ctx), network, addr)
		if err != nil {
			t.Fatalf("DialContext: %v", err)
		}
		_ = conn.Close()
	default:
		t.Fatalf("unknown contract case %q", name)
	}
	if _, err := fmt.Fprintf(os.Stdout, "pid=%d\n", os.Getpid()); err != nil {
		t.Fatalf("reporting the child pid: %v", err)
	}
}

// contractChildEnvOf returns the environment with the named entries replaced,
// so a value in the parent cannot shadow the one the child needs, and with the
// stub switch cleared so TestMain runs the tests instead of a stub.
func contractChildEnvOf(overrides ...string) []string {
	blocked := map[string]bool{"E2E_NODE_STUB": true}
	for _, kv := range overrides {
		blocked[strings.SplitN(kv, "=", 2)[0]] = true
	}
	env := make([]string, 0, len(os.Environ())+len(overrides))
	for _, kv := range os.Environ() {
		if !blocked[strings.SplitN(kv, "=", 2)[0]] {
			env = append(env, kv)
		}
	}
	return append(env, overrides...)
}
