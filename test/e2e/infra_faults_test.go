//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/harness"
)

// faultDialBound is the long fallback for the dial probes and state waits in
// this file: the success path answers at once, so it only decides how long a
// probe that never answers takes to fail.
const faultDialBound = harness.EventTimeout

// faultFailBound is the short bound in this file: one second keeps a refused
// dial fast and bounds the wait on a cut connection and the post-Restore polls.
const faultFailBound = time.Second

// TestInfraNAT checks that the NAT topology is one-directional: hostB reaches
// hostA only through the router's forwarder, hostA cannot reach hostB, the
// forwarder dials the upstream from the router's wan address, and hostA's view
// presents the router's lanb address as its own.
func TestInfraNAT(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoNAT)

	c.HoldPort(t, "hostA", ":17443")
	c.HoldPort(t, "hostB", ":17443")

	public := c.PublicAddr("hostA", "17443")
	if !c.TCPReachable(t, "hostB", public, faultDialBound) {
		t.Fatalf("hostB cannot reach hostA at %s; the NAT topology is not connected", public)
	}

	hostAWan := net.JoinHostPort(c.Addr("hostA", "wan"), "17443")
	if c.TCPReachable(t, "hostB", hostAWan, faultFailBound) {
		t.Fatalf("hostB reached hostA's own wan address %s; the forwarder must be the only path", hostAWan)
	}

	hostB := net.JoinHostPort(c.Addr("hostB", "lanb"), "17443")
	if c.TCPReachable(t, "hostA", hostB, faultFailBound) {
		t.Fatalf("hostA reached hostB at %s; it must not be able to reach a host behind the router", hostB)
	}

	routerWan := c.Addr("router", "wan")
	harness.Eventually(t, faultDialBound, "the fwd forwarder to dial the upstream from the router's wan address", func() (bool, string) {
		for _, conn := range c.Forward("router", "fwd").Conns(t) {
			if host, _, err := net.SplitHostPort(conn.UpstreamLocal); err == nil && host == routerWan {
				return true, ""
			}
		}
		return false, "no forwarded connection has an upstream source on " + routerWan
	})

	natHostAView(t, c)
}

// natHostAView checks that hostA's view presents the router's lanb address on
// the wan interface that carries its default route.
func natHostAView(t *testing.T, c *harness.Cluster) {
	t.Helper()
	dir := filepath.Join(c.CTLDir(t, "hostA"), "net")

	route, err := os.ReadFile(filepath.Join(dir, "route"))
	if err != nil {
		t.Fatalf("reading hostA's view route: %v", err)
	}
	dev := ""
	for _, line := range strings.Split(strings.TrimSpace(string(route)), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[0] == "Iface" || fields[1] != "00000000" {
			continue
		}
		dev = fields[0]
	}
	if dev == "" {
		t.Fatalf("hostA's view has no IPv4 default route: %q", route)
	}

	// The view overrides the interface that carries hostA's real wan address.
	wan := c.Addr("hostA", "wan")
	res := c.Node("hostA").Exec(t, []string{"ip", "-o", "-4", "addr", "show", "to", wan}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("hostA: finding the interface carrying %s: exit %d: %s", wan, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	fields := strings.Fields(res.Stdout)
	if len(fields) < 2 {
		t.Fatalf("hostA: no interface carries %s: %q", wan, res.Stdout)
	}
	wanDev := strings.TrimSuffix(fields[1], ":")
	if dev != wanDev {
		t.Fatalf("hostA's view routes by default over %s, want the wan interface %s", dev, wanDev)
	}

	addrs, err := os.ReadFile(filepath.Join(dir, "ifaddrs"))
	if err != nil {
		t.Fatalf("reading hostA's view ifaddrs: %v", err)
	}
	want := netip.PrefixFrom(netip.MustParseAddr(c.Addr("router", "lanb")), 24).Masked()
	for _, line := range strings.Split(strings.TrimSpace(string(addrs)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 || fields[0] != wanDev {
			continue
		}
		prefix, err := netip.ParsePrefix(fields[1])
		if err == nil && prefix.Masked() == want {
			return
		}
	}
	t.Fatalf("hostA's view does not present the router's lanb address %s on %s: %q", want, wanDev, addrs)
}

// TestInfraCutRestore checks that Cut ends established connections at once,
// that new connections fail fast with a refused dial rather than hanging, and
// that Restore brings the network back.
func TestInfraCutRestore(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoNAT)

	c.HoldPort(t, "hostA", ":17443")
	addr := c.PublicAddr("hostA", "17443")
	if !c.TCPReachable(t, "hostB", addr, faultDialBound) {
		t.Fatalf("hostB cannot reach hostA at %s before the cut", addr)
	}

	c.OpenConn(t, "hostB", addr)
	harness.Eventually(t, faultDialBound, "hostB to list the established connection", func() (bool, string) {
		conns := c.Conns(t, "hostB", addr)
		return len(conns) >= 1, fmt.Sprintf("%d established connections", len(conns))
	})
	// The forwarder accepted the connection before dialing hostA, so hostA must
	// show its accepted side before the cut: otherwise a cut that only tore down
	// hostB's side would still pass.
	harness.Eventually(t, faultDialBound, "hostA to accept the connection", func() (bool, string) {
		got := establishedOnLocalPort(t, c, "hostA", 17443)
		return got >= 1, fmt.Sprintf("%d established connections on hostA's port 17443", got)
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

// TestInfraDialProxyRecording checks that the dialer's proxy sees real traffic:
// three probes are three attempts, the bytes an OpenConn connection writes are
// upstream bytes, and a plaintext marker in a recording is found by Scan and
// rejected as TLS by TLSRecords.
func TestInfraDialProxyRecording(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoNAT)

	c.HoldPort(t, "hostA", ":17443")
	addr := c.PublicAddr("hostA", "17443")
	hostA, _, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("splitting the public address %q: %v", addr, err)
	}

	// The probes and OpenConn are the agent's own dials, so the attempt list is
	// read with the agent option; Record covers connections dialed after it.
	proxy := c.DialProxy(t, "hostB")
	known := make(map[string]bool)
	for _, conn := range proxy.ConnsIncludingAgent(hostA, true) {
		known[conn.ID] = true
	}
	proxy.Record(hostA, 0)

	for i := 0; i < 3; i++ {
		if !c.TCPReachable(t, "hostB", addr, faultDialBound) {
			t.Fatalf("connection %d from hostB to %s failed", i+1, addr)
		}
	}
	attempts := 0
	for _, conn := range proxy.ConnsIncludingAgent(hostA, true) {
		if !known[conn.ID] {
			attempts++
		}
	}
	if attempts != 3 {
		t.Fatalf("the dial proxy recorded %d attempts, want 3", attempts)
	}

	// The bytes written on a connection OpenConn opened count upstream.
	bytesUp := c.DialBytes(t, "hostB", hostA)
	id := c.OpenConn(t, "hostB", addr)
	c.WriteConn(t, "hostB", id, bytes.Repeat([]byte("0"), 10000))
	harness.Eventually(t, faultDialBound, "the dial proxy to carry the 10000 bytes upstream", func() (bool, string) {
		up, _ := bytesUp()
		return up >= 10000, fmt.Sprintf("the proxy carried %d bytes upstream", up)
	})

	// The marker is plaintext and goes on a fresh connection, so the parse
	// failure names the marker rather than the 10000 filler bytes above. Scan
	// finds it and TLSRecords rejects the direction.
	const marker = "E2E-PLAINTEXT-MARKER"
	markerConn := c.OpenConn(t, "hostB", addr)
	c.WriteConn(t, "hostB", markerConn, []byte(marker))
	var recorded harness.DialConn
	conns := proxy.ConnsIncludingAgent(hostA, true)
	for i := len(conns) - 1; i >= 0; i-- {
		if !known[conns[i].ID] {
			recorded = conns[i]
			break
		}
	}
	if recorded.ID == "" {
		t.Fatal("the dial proxy recorded no attempt for the connection OpenConn opened")
	}
	harness.Eventually(t, faultDialBound, "Scan to find the plaintext marker", func() (bool, string) {
		found := proxy.Scan(recorded.ID, [][]byte{[]byte(marker)})
		return len(found) == 1 && found[0], "the marker is not in the recording"
	})
	client := ctl.Dial(filepath.Join(c.CTLDir(t, "hostB"), "ctl.sock"))
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), faultDialBound)
	defer cancel()
	if _, err := client.DialProxyTLSRecords(ctx, ctl.DialProxyTLSRecordsRequest{ID: recorded.ID, Direction: "up"}); err == nil {
		t.Fatalf("TLSRecords parsed the plaintext recording of connection %s as TLS", recorded.ID)
	} else if !strings.Contains(err.Error(), "TLS record") {
		t.Fatalf("TLSRecords rejected connection %s with %v, want an error from the TLS record parser", recorded.ID, err)
	}
}

// TestInfraBlock checks that Block stops only the blocked direction, that the
// dialing proxy counts the refused dial, and that its undo restores the
// address.
func TestInfraBlock(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoNAT)

	c.HoldPort(t, "hostA", ":17443")
	wan := c.PublicAddr("hostA", "17443")
	wan2 := c.PublicAddr2("hostA", "17443")
	wanAddr, _, err := net.SplitHostPort(wan)
	if err != nil {
		t.Fatalf("splitting the public address %q: %v", wan, err)
	}
	if !c.TCPReachable(t, "hostB", wan, faultDialBound) {
		t.Fatalf("hostB cannot reach hostA at %s before the block", wan)
	}

	dials := c.DialCounter(t, "hostB", wanAddr)
	undo := c.Block(t, "hostB", wanAddr)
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
		t.Fatalf("DialCounter counted %d dials to %s, want the refused one", got, wanAddr)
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
	forwarded := c.PublicAddr("hostA", "17443")
	if !c.TCPReachable(t, "hostB", forwarded, faultDialBound) {
		t.Fatalf("hostB cannot reach the forwarded port %s", forwarded)
	}

	// The forwarder accepts the connection before it dials the upstream, so a
	// connection from hostB is proof only when the forwarder also recorded the
	// upstream local address it dialed from.
	harness.Eventually(t, faultDialBound, "the forwarder to record its upstream local address", func() (bool, string) {
		for _, conn := range c.Forward("router", "fwd").Conns(t) {
			if conn.UpstreamLocal != "" {
				return true, ""
			}
		}
		return false, fmt.Sprintf("no forwarded connection to %s has an upstream local address", forwarded)
	})

	direct := net.JoinHostPort(c.Addr("hostA", "lana"), "17443")
	if c.TCPReachable(t, "hostB", direct, faultFailBound) {
		t.Fatalf("hostB reached hostA's own address %s; only the forwarded port may work", direct)
	}
}

// TestInfraMITMRedirect checks that hostB cannot reach hostA's own address and
// that a connection to the public address is established on the router, where
// the relay listens, and never reaches hostA.
func TestInfraMITMRedirect(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoMITM)

	c.HoldPort(t, "router", ":17443")
	c.HoldPort(t, "hostA", ":17443")

	direct := net.JoinHostPort(c.Addr("hostA", "wan"), "17443")
	if c.TCPReachable(t, "hostB", direct, faultFailBound) {
		t.Fatalf("hostB reached hostA's own address %s; only the public address may work", direct)
	}

	// Keep the connection open: a probe that closes at once leaves nothing to
	// count as established.
	c.OpenConn(t, "hostB", c.PublicAddr("hostA", "17443"))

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
