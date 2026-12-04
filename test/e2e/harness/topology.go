package harness

import (
	"crypto/rand"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"testing"
)

// flatFaultPlan has every endpoint reach every other at the other's address on
// the topology's single shared network.
func flatFaultPlan(addr func(node, network string) string) faultPlan {
	return faultPlan{targets: func(from, to string) []string {
		if from == to {
			return nil
		}
		return []string{addr(to, "net")}
	}}
}

// natFaultPlan has hostB reach hostA through either of the router's two
// forwarded addresses. hostA has no path to hostB.
func natFaultPlan(addr func(node, network string) string) faultPlan {
	return faultPlan{targets: func(from, to string) []string {
		if from == "hostB" && to == "hostA" {
			return []string{addr("router", "lanb"), addr("router", "lanb2")}
		}
		return nil
	}}
}

// mitmFaultPlan has hostB reach hostA through the router's interceptor address.
// hostA has no path to hostB.
func mitmFaultPlan(addr func(node, network string) string) faultPlan {
	return faultPlan{targets: func(from, to string) []string {
		if from == "hostB" && to == "hostA" {
			return []string{addr("router", "lanb")}
		}
		return nil
	}}
}

// portForwardFaultPlan has hostB dial hostA only through the router's forwarded
// address; hostA's own address is not routable from hostB.
func portForwardFaultPlan(addr func(node, network string) string) faultPlan {
	return faultPlan{targets: func(from, to string) []string {
		if from == "hostB" && to == "hostA" {
			return []string{addr("router", "wan")}
		}
		return nil
	}}
}

// brokerPort is the port the Brokers listen on in the routed topologies.
const brokerPort = "17443"

// TopoNAT puts hostA and hostB on separate internal networks joined only by the
// router, which forwards hostB's connections to hostA. hostA presents the
// router's lanb address as its own, so hostB dials the router.
var TopoNAT = Topology{
	file:     "nat.yaml",
	nodes:    []string{"hostA", "router", "hostB"},
	networks: map[string]string{"hostA": "wan", "router": "wan", "hostB": "lanb"},
	envFunc: func(t *testing.T) map[string]string {
		subnets := allocRoutedSubnets(t)
		return map[string]string{
			"NAT_WAN_SUBNET":   subnets[0],
			"NAT_LANB_SUBNET":  subnets[1],
			"NAT_LANB2_SUBNET": subnets[2],
		}
	},
	init: func(t *testing.T, c *Cluster) {
		upstream := net.JoinHostPort(c.Addr("hostA", "wan"), brokerPort)
		c.StartForward(t, "router", "fwd", ForwardSpec{
			Listen:   net.JoinHostPort(c.Addr("router", "lanb"), brokerPort),
			Upstream: upstream,
		})
		c.StartForward(t, "router", "fwd2", ForwardSpec{
			Listen:   net.JoinHostPort(c.Addr("router", "lanb2"), brokerPort),
			Upstream: upstream,
		})
		c.SetNetView(t, "hostA", lanbView(t, c))
	},
	faults: natFaultPlan,
}

// TopoMITM has the networks of TopoNAT and the same view for hostA. A scenario
// starts the interceptor on the router's port 17443.
var TopoMITM = Topology{
	file:     "mitm.yaml",
	nodes:    []string{"hostA", "router", "hostB"},
	networks: map[string]string{"hostA": "wan", "router": "wan", "hostB": "lanb"},
	envFunc: func(t *testing.T) map[string]string {
		subnets := allocRoutedSubnets(t)
		return map[string]string{
			"MITM_WAN_SUBNET":   subnets[0],
			"MITM_LANB_SUBNET":  subnets[1],
			"MITM_LANB2_SUBNET": subnets[2],
		}
	},
	init: func(t *testing.T, c *Cluster) {
		c.SetNetView(t, "hostA", lanbView(t, c))
	},
	faults: mitmFaultPlan,
}

// TopoPortForward puts hostA behind a router whose port 17443 is forwarded to
// hostA. hostB can reach hostA only through that forwarded port; hostA's own
// address is not routable from hostB.
var TopoPortForward = Topology{
	file:     "portfwd.yaml",
	nodes:    []string{"hostA", "router", "hostB"},
	networks: map[string]string{"hostA": "lana", "router": "lana", "hostB": "wan"},
	envFunc: func(t *testing.T) map[string]string {
		subnets := allocRoutedSubnets(t)
		return map[string]string{
			"PORTFWD_LANA_SUBNET": subnets[0],
			"PORTFWD_WAN_SUBNET":  subnets[1],
		}
	},
	init: func(t *testing.T, c *Cluster) {
		c.StartForward(t, "router", "fwd", ForwardSpec{
			Listen:   net.JoinHostPort(c.Addr("router", "wan"), brokerPort),
			Upstream: net.JoinHostPort(c.Addr("hostA", "lana"), brokerPort),
		})
		c.SetNetView(t, "hostA", NetView{Default4: "lana"})
	},
	faults: portForwardFaultPlan,
}

// lanbView returns hostA's view: wan is the default-route network, and its
// address is the router's lanb address.
func lanbView(t *testing.T, c *Cluster) NetView {
	t.Helper()
	// The allocator hands out /24 blocks, so the lanb address's /24 is its
	// network's prefix.
	prefix := netip.PrefixFrom(netip.MustParseAddr(c.Addr("router", "lanb")), 24)
	return NetView{
		Default4: "wan",
		Addrs4:   map[string][]netip.Prefix{"wan": {prefix}},
	}
}

// PublicAddr returns the host:port the far side dials to reach node. On the
// routed topologies that is the router's forwarded address; a topology that
// forwards nothing returns node's own address on its network.
func (c *Cluster) PublicAddr(node, port string) string {
	if node == "hostA" {
		switch c.topology.file {
		case "nat.yaml", "mitm.yaml":
			return net.JoinHostPort(c.Addr("router", "lanb"), port)
		case "portfwd.yaml":
			return net.JoinHostPort(c.Addr("router", "wan"), port)
		}
	}
	return net.JoinHostPort(c.Addr(node, c.topology.networks[node]), port)
}

// PublicAddr2 returns the second forwarded address hostB can dial to reach
// hostA: the router's lanb2 address. Only TopoNAT has one, and only hostA has a
// path to it.
func (c *Cluster) PublicAddr2(node, port string) string {
	addr, err := c.publicAddr2(node, port)
	if err != nil {
		c.t.Fatalf("harness: %v", err)
	}
	return addr
}

func (c *Cluster) publicAddr2(node, port string) (string, error) {
	if c.topology.file != "nat.yaml" {
		return "", fmt.Errorf("PublicAddr2 is only defined on the NAT topology, not %q", c.topology.file)
	}
	if node != "hostA" {
		return "", fmt.Errorf("PublicAddr2 addresses hostA, not %q", node)
	}
	return net.JoinHostPort(c.Addr("router", "lanb2"), port), nil
}

// TopoFlat returns a topology of n hosts on one flat network, named hostA to
// hostD. n must be between 2 and 4.
func TopoFlat(n int) Topology {
	if n < 2 || n > 4 {
		panic(fmt.Sprintf("harness.TopoFlat: n must be between 2 and 4, got %d", n))
	}
	all := []string{"hostA", "hostB", "hostC", "hostD"}
	nodes := append([]string(nil), all[:n]...)
	networks := make(map[string]string, n)
	views := make(map[string]NetView, n)
	for _, node := range nodes {
		networks[node] = "net"
		views[node] = NetView{Default4: "net"}
	}
	return Topology{
		file:     "flat.yaml",
		nodes:    nodes,
		networks: networks,
		views:    views,
		env:      map[string]string{"COMPOSE_PROFILES": strconv.Itoa(n)},
		faults:   flatFaultPlan,
	}
}

// TopoRelay returns a topology of brokers Broker nodes and relays relay nodes
// on one flat network: hostA to hostD, then relay1 and relay2. It panics unless
// brokers is between 2 and 4 and relays between 1 and 2.
func TopoRelay(brokers, relays int) Topology {
	if brokers < 2 || brokers > 4 {
		panic(fmt.Sprintf("harness.TopoRelay: brokers must be between 2 and 4, got %d", brokers))
	}
	if relays < 1 || relays > 2 {
		panic(fmt.Sprintf("harness.TopoRelay: relays must be between 1 and 2, got %d", relays))
	}
	allBrokers := []string{"hostA", "hostB", "hostC", "hostD"}
	allRelays := []string{"relay1", "relay2"}
	nodes := append(append([]string(nil), allBrokers[:brokers]...), allRelays[:relays]...)
	networks := make(map[string]string, len(nodes))
	views := make(map[string]NetView, len(nodes))
	for _, node := range nodes {
		networks[node] = "net"
		views[node] = NetView{Default4: "net"}
	}
	var profiles []string
	if brokers >= 3 {
		profiles = append(profiles, "hostC")
	}
	if brokers >= 4 {
		profiles = append(profiles, "hostD")
	}
	if relays >= 2 {
		profiles = append(profiles, "relay2")
	}
	return Topology{
		file:     "relay.yaml",
		nodes:    nodes,
		networks: networks,
		views:    views,
		env:      map[string]string{"COMPOSE_PROFILES": strings.Join(profiles, ",")},
		faults:   flatFaultPlan,
	}
}

// TopoFlatV6 has hostA and hostB on one dual-stack network and hostB on a
// second dual-stack network. The Brokers read an IPv4 default route from the
// view; the view has no IPv6 default route unless a test writes one.
var TopoFlatV6 = Topology{
	file:     "flatv6.yaml",
	nodes:    []string{"hostA", "hostB"},
	networks: map[string]string{"hostA": "net", "hostB": "net"},
	views: map[string]NetView{
		"hostA": {Default4: "net"},
		"hostB": {Default4: "net"},
	},
	envFunc: func(t *testing.T) map[string]string {
		return map[string]string{
			"V6_NET":  randomULA(1),
			"V6_VIRT": randomULA(2),
		}
	},
}

func randomULA(suffix byte) string {
	var b [5]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("harness: generating an IPv6 prefix: %v", err))
	}
	return fmt.Sprintf("fd%02x:%02x%02x:%02x%02x:%x::/64", b[0], b[1], b[2], b[3], b[4], suffix)
}

// blockHostEgress empties every node's /etc/resolv.conf, because this Docker
// writes the host's resolver into the container instead of the embedded
// 127.0.0.11.
func (c *Cluster) blockHostEgress(t testing.TB) {
	t.Helper()
	for _, node := range c.order {
		for _, network := range c.Networks(node) {
			c.Root(t, node, "iptables", "-A", "OUTPUT", "-d", c.Gateway(node, network), "-j", "DROP")
		}
		c.Root(t, node, "sh", "-c", ": > /etc/resolv.conf")
	}
}

// RemoveDefaultRoute deletes node's IPv4 default route and asserts that none
// remains; this is not best effort, because a kept route and a router that drops
// packets look the same to a probe that only times out.
func (c *Cluster) RemoveDefaultRoute(t testing.TB, node string) {
	t.Helper()
	c.Root(t, node, "ip", "route", "del", "default")
	c.AssertNoDefaultRoute(t, node)
}

// AssertNoDefaultRoute fails when node has an IPv4 default route.
func (c *Cluster) AssertNoDefaultRoute(t testing.TB, node string) {
	t.Helper()
	if out := strings.TrimSpace(c.Root(t, node, "ip", "route", "show", "default")); out != "" {
		t.Fatalf("harness: node %s has a default route: %q", node, out)
	}
}

func (c *Cluster) device(t testing.TB, node, network string) string {
	t.Helper()
	addr := c.Addr(node, network)
	out := c.Root(t, node, "ip", "-o", "-4", "addr", "show", "to", addr)
	fields := strings.Fields(out)
	if len(fields) < 2 {
		t.Fatalf("harness: node %s: no interface carries %s: %q", node, addr, out)
	}
	return strings.TrimSuffix(fields[1], ":")
}

func (c *Cluster) subnet(t testing.TB, node, dev string) string {
	t.Helper()
	out := c.Root(t, node, "ip", "-o", "-4", "route", "show", "dev", dev, "scope", "link")
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 && strings.Contains(fields[0], "/") {
			return fields[0]
		}
	}
	t.Fatalf("harness: node %s: no subnet on %s: %q", node, dev, out)
	return ""
}
