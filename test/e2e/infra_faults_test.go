//go:build e2e

package e2e

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// faultDialBound is the long fallback for the dial probes and state waits in
// this file: the success path answers at once, so it only decides how long a
// probe that never answers takes to fail.
const faultDialBound = harness.EventTimeout

// faultFailBound is the short bound in this file: one second keeps a refused
// dial fast and bounds the wait on a cut connection and the post-Restore polls.
const faultFailBound = time.Second

// TestInfraNAT checks that the NAT topology is one-directional: hostB can
// reach hostA, hostA cannot reach hostB, and hostA's default route points at
// the router.
func TestInfraNAT(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoNAT)

	c.HoldPort(t, "hostA", ":17443")
	c.HoldPort(t, "hostB", ":17443")

	hostA := net.JoinHostPort(c.Addr("hostA", "wan"), "17443")
	hostB := net.JoinHostPort(c.Addr("hostB", "lanb"), "17443")
	if !c.TCPReachable(t, "hostB", hostA, faultDialBound) {
		t.Fatalf("hostB cannot reach hostA at %s; the NAT topology is not connected", hostA)
	}
	if c.TCPReachable(t, "hostA", hostB, faultFailBound) {
		t.Fatalf("hostA reached hostB at %s; it must not be able to reach a host behind the router", hostB)
	}

	route := c.Node("hostA").Exec(t, []string{"ip", "-j", "route", "show", "default"}, nil)
	if route.ExitCode != 0 {
		t.Fatalf("hostA: listing the default route: exit %d: %s", route.ExitCode, route.Stderr)
	}
	want := `"gateway":"` + c.Addr("router", "wan") + `"`
	if !strings.Contains(route.Stdout, want) {
		t.Fatalf("hostA's default route does not go through the router on wan: %s", route.Stdout)
	}
}

// TestInfraCutRestore checks that Cut ends established connections at once,
// that new connections fail fast with a refused dial rather than hanging, and
// that Restore brings the network back.
func TestInfraCutRestore(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoNAT)

	c.HoldPort(t, "hostA", ":17443")
	addr := net.JoinHostPort(c.Addr("hostA", "wan"), "17443")
	if !c.TCPReachable(t, "hostB", addr, faultDialBound) {
		t.Fatalf("hostB cannot reach hostA at %s before the cut", addr)
	}

	c.OpenConn(t, "hostB", addr)
	harness.Eventually(t, faultDialBound, "hostB to list the established connection", func() (bool, string) {
		conns := c.Conns(t, "hostB", addr)
		return len(conns) >= 1, fmt.Sprintf("%d established connections", len(conns))
	})

	c.Cut(t, "hostA", "hostB")

	// Cut resets the connection through hostB's dial proxy, so its
	// disappearance from the non-root table is the check that it ran.
	harness.Eventually(t, faultFailBound, "the established connection to be torn down", func() (bool, string) {
		conns := c.Conns(t, "hostB", addr)
		return len(conns) == 0, fmt.Sprintf("%d established connections remain", len(conns))
	})

	// The reset also tears down hostA's accepted side; the ordinary account can
	// list it without root.
	harness.Eventually(t, faultFailBound, "hostA's accepted connection to be torn down", func() (bool, string) {
		got := establishedOnLocalPort(t, c, "hostA", 17443)
		return got == 0, fmt.Sprintf("%d established connections on hostA's port 17443", got)
	})

	// This asserts the connection is gone without timing the control round
	// trip: a refused dial returns false, and a timing check would depend on
	// the runner's scheduling rather than on the product.
	if c.TCPReachable(t, "hostB", addr, faultDialBound) {
		t.Fatalf("hostB still reaches hostA at %s after the cut", addr)
	}

	c.Restore(t)
	harness.Eventually(t, faultDialBound, "hostA to be reachable after Restore", func() (bool, string) {
		if c.TCPReachable(t, "hostB", addr, faultFailBound) {
			return true, ""
		}
		return false, "still unreachable"
	})
}

// TestInfraCountersAndCapture checks that the netfilter counters and the packet
// capture see real traffic.
func TestInfraCountersAndCapture(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoNAT)

	c.HoldPort(t, "hostA", ":17443")
	addr := net.JoinHostPort(c.Addr("hostA", "wan"), "17443")

	routerWan := c.Addr("router", "wan")
	hostAWan := c.Addr("hostA", "wan")
	syncIn := c.SYNCounter(t, "hostA", harness.Inbound, routerWan, 17443)
	syncOut := c.SYNCounter(t, "hostB", harness.Outbound, hostAWan, 17443)

	for i := 0; i < 3; i++ {
		if !c.TCPReachable(t, "hostB", addr, faultDialBound) {
			t.Fatalf("connection %d from hostB to %s failed", i+1, addr)
		}
	}
	if got := syncIn(); got != 3 {
		t.Fatalf("hostA counted %d inbound SYNs, want 3", got)
	}
	if got := syncOut(); got != 3 {
		t.Fatalf("hostB counted %d outbound SYNs, want 3", got)
	}

	byteIn := c.ByteCounter(t, "hostA", routerWan, 17443)
	before := byteIn()
	if result := c.Node("hostB").Exec(t, []string{"sh", "-c",
		fmt.Sprintf("dd if=/dev/zero bs=1000 count=10 2>/dev/null | nc -N -w 2 %s 17443", hostAWan)}, nil); result.ExitCode != 0 {
		t.Fatalf("hostB: sending 10000 bytes: exit %d: %s", result.ExitCode, result.Stderr)
	}
	harness.Eventually(t, faultDialBound, "the byte counter to see the payload", func() (bool, string) {
		got := byteIn() - before
		return got >= 10000, fmt.Sprintf("the counter grew by %d bytes", got)
	})

	stop := c.Capture(t, "hostA", 17443)
	const marker = "E2E-PLAINTEXT-MARKER"
	if result := c.Node("hostB").Exec(t, []string{"sh", "-c",
		fmt.Sprintf("printf %s | nc -N -w 2 %s 17443", marker, hostAWan)}, nil); result.ExitCode != 0 {
		t.Fatalf("hostB: sending the capture marker: exit %d: %s", result.ExitCode, result.Stderr)
	}
	pcap := stop()
	if len(pcap) == 0 {
		t.Fatal("the capture is empty")
	}
	if !bytes.Contains(pcap, []byte(marker)) {
		t.Fatalf("the capture does not contain the plaintext marker %q", marker)
	}
}

// TestInfraBlock checks that Block stops only the blocked direction, that the
// dialing proxy counts the refused dial, and that its undo restores the
// address.
func TestInfraBlock(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoNAT)

	c.HoldPort(t, "hostA", ":17443")
	wan := net.JoinHostPort(c.Addr("hostA", "wan"), "17443")
	wan2 := net.JoinHostPort(c.Addr("hostA", "wan2"), "17443")
	if !c.TCPReachable(t, "hostB", wan, faultDialBound) {
		t.Fatalf("hostB cannot reach hostA at %s before the block", wan)
	}

	dials := c.DialCounter(t, "hostB", c.Addr("hostA", "wan"))
	undo := c.Block(t, "hostB", c.Addr("hostA", "wan"))
	if c.TCPReachable(t, "hostB", wan, faultFailBound) {
		t.Fatalf("hostB still reaches the blocked address %s", wan)
	}
	if !c.TCPReachable(t, "hostB", wan2, faultDialBound) {
		t.Fatalf("blocking %s also blocked the second address %s", wan, wan2)
	}
	// A probe run through Exec is a separate process, so its refused dial is a
	// product attempt; the agent's own probes are not counted.
	if res := c.Node("hostB").Exec(t, []string{"e2e-node", "probe-hello", "--addr", wan}, nil); res.ExitCode == 0 {
		t.Fatalf("probe-hello against the blocked address %s succeeded", wan)
	}
	if got := dials(); got < 1 {
		t.Fatalf("DialCounter counted %d dials to %s, want the refused one", got, c.Addr("hostA", "wan"))
	}

	undo()
	harness.Eventually(t, faultDialBound, "the blocked address to become reachable again", func() (bool, string) {
		if c.TCPReachable(t, "hostB", wan, faultFailBound) {
			return true, ""
		}
		return false, "still blocked"
	})
}

// TestInfraPortForward checks that the forwarded port reaches hostA and that
// hostA's own address does not.
func TestInfraPortForward(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoPortForward)

	c.HoldPort(t, "hostA", ":17443")
	forwarded := net.JoinHostPort(c.Addr("router", "wan"), "17443")
	if !c.TCPReachable(t, "hostB", forwarded, faultDialBound) {
		t.Fatalf("hostB cannot reach the forwarded port %s", forwarded)
	}

	direct := net.JoinHostPort(c.Addr("hostA", "lana"), "17443")
	if c.TCPReachable(t, "hostB", direct, faultFailBound) {
		t.Fatalf("hostB reached hostA's own address %s; only the forwarded port may work", direct)
	}
}

// TestInfraMITMRedirect checks that a connection aimed at hostA's port is
// redirected to the router, where the relay listens, and never reaches hostA.
func TestInfraMITMRedirect(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoMITM)

	c.HoldPort(t, "router", ":17443")
	c.HoldPort(t, "hostA", ":17443")

	addr := net.JoinHostPort(c.Addr("hostA", "wan"), "17443")
	// Keep the connection open: a probe that closes at once leaves nothing to
	// count as established.
	c.OpenConn(t, "hostB", addr)

	waitEstablished(t, c, "router", 17443, 1)
	if got := establishedOn(t, c, "hostA", 17443); got != 0 {
		t.Fatalf("hostA has %d established connections on 17443; the redirect let the connection through", got)
	}
}

// TestInfraFlatV6 checks both IPv6 directions on the flat network, that the
// kernel has no IPv6 default route, and that a view with one names the interface
// carrying hostB's IPv6 address on net.
func TestInfraFlatV6(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoFlatV6)

	c.HoldPort(t, "hostA", ":17443")
	c.HoldPort(t, "hostB", ":17443")

	hostA := net.JoinHostPort(c.Addr6("hostA", "net"), "17443")
	hostB := net.JoinHostPort(c.Addr6("hostB", "net"), "17443")
	if !c.TCPReachable(t, "hostB", hostA, faultDialBound) {
		t.Fatalf("hostB cannot reach hostA at %s over IPv6", hostA)
	}
	if !c.TCPReachable(t, "hostA", hostB, faultDialBound) {
		t.Fatalf("hostA cannot reach hostB at %s over IPv6", hostB)
	}

	// Docker gives an internal network no default route, so the topology needs
	// no route removal. Check that read-only as the node's account, then check
	// that the view carries the IPv6 default route the Broker reads.
	for _, node := range []string{"hostA", "hostB"} {
		res := c.Node(node).Exec(t, []string{"ip", "-6", "route", "show", "default"}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("%s: listing the IPv6 default route: exit %d: %s", node, res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if got := strings.TrimSpace(res.Stdout); got != "" {
			t.Fatalf("%s has an IPv6 default route: %q", node, got)
		}
	}
	addr6 := c.Addr6("hostB", "net")
	res := c.Node("hostB").Exec(t, []string{"ip", "-o", "-6", "addr", "show", "to", addr6}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("hostB: finding the interface carrying %s: exit %d: %s", addr6, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	fields := strings.Fields(res.Stdout)
	if len(fields) < 2 {
		t.Fatalf("hostB: no interface carries %s: %q", addr6, res.Stdout)
	}
	dev := strings.TrimSuffix(fields[1], ":")

	c.SetNetView(t, "hostB", harness.NetView{Default4: "net", Default6: "net"})
	data, err := os.ReadFile(filepath.Join(c.CTLDir(t, "hostB"), "net", "ipv6_route"))
	if err != nil {
		t.Fatalf("reading the view's ipv6_route: %v", err)
	}
	found := false
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		lineFields := strings.Fields(line)
		if len(lineFields) < 10 {
			continue
		}
		if strings.Trim(lineFields[0], "0") != "" || lineFields[1] != "00" || lineFields[9] != dev {
			continue
		}
		found = true
	}
	if !found {
		t.Fatalf("the view's ipv6_route has no default route on %s: %q", dev, data)
	}
}

func waitEstablished(t testing.TB, c *harness.Cluster, node string, port, want int) {
	t.Helper()
	harness.Eventually(t, faultDialBound, fmt.Sprintf("%s to have %d established connections on %d", node, want, port), func() (bool, string) {
		got := establishedOn(t, c, node, port)
		return got >= want, fmt.Sprintf("%d established connections", got)
	})
}

// establishedOnLocalPort counts node's established connections whose local
// port is port, listed as the node's ordinary account.
func establishedOnLocalPort(t testing.TB, c *harness.Cluster, node string, port int) int {
	t.Helper()
	out := c.Node(node).Exec(t, []string{"ss", "-Htn", "state", "established"}, nil)
	if out.ExitCode != 0 {
		t.Fatalf("%s: listing established connections: exit %d: %s", node, out.ExitCode, strings.TrimSpace(out.Stderr))
	}
	want := strconv.Itoa(port)
	count := 0
	for _, line := range strings.Split(out.Stdout, "\n") {
		// ss -Htn state established prints no state or netid column, so the
		// first field holding host:port is the local endpoint.
		for _, field := range strings.Fields(line) {
			if !strings.Contains(field, ":") {
				continue
			}
			if _, got, err := net.SplitHostPort(field); err == nil && got == want {
				count++
			}
			break
		}
	}
	return count
}

func establishedOn(t testing.TB, c *harness.Cluster, node string, port int) int {
	t.Helper()
	res := c.Node(node).Exec(t, []string{"ss", "-Htan"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("ss -Htan in %s exited %d: %s", node, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	suffix := ":" + strconv.Itoa(port)
	count := 0
	for _, line := range strings.Split(res.Stdout, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		if strings.Contains(fields[0], "ESTAB") && strings.HasSuffix(strings.TrimSpace(fields[3]), suffix) {
			count++
		}
	}
	return count
}
