//go:build e2e

package e2e

import (
	"net"
	"net/netip"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
)

// egressProbeBound bounds one probe that must find no way out: a refused or
// unreachable destination fails at once, and the bound only keeps a silent
// drop from hanging the test.
const egressProbeBound = 2 * time.Second

// egressTargets are the public addresses no container may reach.
var egressTargets = []struct {
	what string
	addr string
}{
	{"a public resolver", "1.1.1.1:443"},
}

// egressTargets6 are the public IPv6 addresses the dual-stack topology must not
// reach.
var egressTargets6 = []struct {
	what string
	addr string
}{
	{"a public IPv6 resolver", "[2606:4700:4700::1111]:443"},
}

// egressRouteTargets are the public addresses whose route lookup must not find a
// route.
var egressRouteTargets = []string{"1.1.1.1"}

// egressHostServicePorts are the services the test host listens on; the bridge
// gateway of a non-internal network is a host address.
var egressHostServicePorts = []string{"22", "6443", "10250"}

// egressTopology describes the probes one topology takes.
type egressTopology struct {
	name string
	topo harness.Topology
	// routeNodes take the route lookup. It is empty when the topology's init
	// installs a default route; the flat topologies install none, so every node
	// is listed.
	routeNodes []string
	// tcpNodes try the public addresses; probeNodes take the gateway and DNS
	// checks. A routed topology keeps the smaller sets it had because its
	// intermediate hosts have a route the endpoints do not.
	tcpNodes   []string
	probeNodes []string
	// publicV6 adds the public IPv6 probe.
	publicV6 bool
}

var egressTopologies = []egressTopology{
	{
		name:       "NAT",
		topo:       harness.TopoNAT,
		routeNodes: []string{"router", "hostB"},
		tcpNodes:   []string{"hostB"},
		probeNodes: []string{"hostA", "router", "hostB"},
	},
	{
		name:       "PortForward",
		topo:       harness.TopoPortForward,
		routeNodes: []string{"router", "hostB"},
		tcpNodes:   []string{"hostB"},
		probeNodes: []string{"hostA", "router", "hostB"},
	},
	{
		name:       "MITM",
		topo:       harness.TopoMITM,
		routeNodes: []string{"router", "hostB"},
		tcpNodes:   []string{"hostB"},
		probeNodes: []string{"hostA", "router", "hostB"},
	},
	{
		name:       "Flat",
		topo:       harness.TopoFlat(2),
		routeNodes: []string{"hostA", "hostB"},
		tcpNodes:   []string{"hostA", "hostB"},
		probeNodes: []string{"hostA", "hostB"},
	},
	{
		name:       "Relay",
		topo:       harness.TopoRelay(2, 1),
		routeNodes: []string{"hostA", "hostB", "relay1"},
		tcpNodes:   []string{"hostA", "hostB", "relay1"},
		probeNodes: []string{"hostA", "hostB", "relay1"},
	},
	{
		name:       "Single",
		topo:       harness.TopoSingle,
		routeNodes: []string{"hostA"},
		tcpNodes:   []string{"hostA"},
		probeNodes: []string{"hostA"},
	},
	{
		name:       "FlatV6",
		topo:       harness.TopoFlatV6,
		routeNodes: []string{"hostA", "hostB"},
		tcpNodes:   []string{"hostA", "hostB"},
		probeNodes: []string{"hostA", "hostB"},
		publicV6:   true,
	},
}

// egressForbiddenPrefixes are the pod and service networks of the k8s node the
// tests run on; a new host route that overlaps either one would take cluster
// traffic away from its own bridges.
var egressForbiddenPrefixes = []netip.Prefix{
	netip.MustParsePrefix("10.244.0.0/16"),
	netip.MustParsePrefix("10.96.0.0/12"),
}

// TestInfraNoEgress checks that no topology has a way out: no route where the
// topology installs none, no public connection, no reachable host service, no
// DNS, and no k8s route or leftover network.
func TestInfraNoEgress(t *testing.T) {
	t.Parallel()

	for _, topo := range egressTopologies {
		topo := topo
		t.Run(topo.name, func(t *testing.T) {
			t.Parallel()

			before := egressHostRoutes(t)
			c := harness.Up(t, topo.topo)
			prefix := egressProjectPrefix(t, c)

			for _, node := range topo.routeNodes {
				egressAssertNoRoute(t, c, node)
			}

			for _, node := range topo.tcpNodes {
				for _, target := range egressTargets {
					if c.TCPReachable(t, node, target.addr, egressProbeBound) {
						t.Errorf("%s: %s reached %s at %s; the topology must not offer a way out", topo.name, node, target.what, target.addr)
					}
				}
				if topo.publicV6 {
					for _, target := range egressTargets6 {
						if c.TCPReachable(t, node, target.addr, egressProbeBound) {
							t.Errorf("%s: %s reached %s at %s; the topology must not offer a way out", topo.name, node, target.what, target.addr)
						}
					}
				}
			}

			for _, node := range topo.probeNodes {
				egressAssertGatewaysUnreachable(t, c, node)
				egressAssertNoDNS(t, c, node)
			}

			egressAssertNoForbiddenRoutes(t, before, egressHostRoutes(t), "while the project is up")
			c.Down()
			egressAssertNoForbiddenRoutes(t, before, egressHostRoutes(t), "after Down")
			egressAssertNoProjectNetworks(t, prefix, "after Down")
		})
	}
}

// The route lookup must print "unreachable" or fail; a route that merely times
// out is not proof, because a router that forwards nothing also times out. The
// lookup is a read and runs as the node's ordinary account.
func egressAssertNoRoute(t *testing.T, c *harness.Cluster, node string) {
	t.Helper()
	for _, dest := range egressRouteTargets {
		res := c.Node(node).Exec(t, []string{"ip", "route", "get", dest}, nil)
		if res.ExitCode != 0 {
			continue
		}
		if !strings.Contains(res.Stdout+res.Stderr, "unreachable") {
			t.Errorf("%s: ip route get %s found a route: %s", node, dest, strings.TrimSpace(res.Stdout+res.Stderr))
		}
	}
}

// egressAssertGatewaysUnreachable probes a gateway port as the node's ordinary
// account. TCPReachable counts only a completed connection: with the isolated
// option removed the host does own the subnet's first address, but a refused
// connection to a port (22, 6443 or 10250) this machine does not serve leaves
// the probe green, so TestComposeNetworksIsolated is what pins the option.
func egressAssertGatewaysUnreachable(t *testing.T, c *harness.Cluster, node string) {
	t.Helper()
	for _, network := range c.Networks(node) {
		gateway, ok := c.GatewayOK(node, network)
		if !ok {
			gateway = egressSubnetGateway(t, c, network)
		}
		for _, port := range egressHostServicePorts {
			addr := net.JoinHostPort(gateway, port)
			if c.TCPReachable(t, node, addr, egressProbeBound) {
				t.Errorf("node %s reached the host service at %s on the bridge gateway of network %s", node, addr, network)
			}
		}
	}
}

// egressSubnetGateway returns the first IPv4 address of the network's subnet as
// Docker reports it. An isolated network names no gateway and gives the host no
// address there, so this address is where a host service would have been. It may
// belong to a container; TCPReachable counts only a completed connection, so a
// refused self-connection is not mistaken for the host. The case where ipam
// names a gateway is excluded by TestComposeNetworksIsolated, so this fallback
// is exactly the address Docker would otherwise have given the host.
func egressSubnetGateway(t *testing.T, c *harness.Cluster, network string) string {
	t.Helper()
	name := c.Project() + "_" + network
	out, err := exec.Command("docker", "network", "inspect", "--format", "{{range .IPAM.Config}}{{.Subnet}}\n{{end}}", name).CombinedOutput()
	if err != nil {
		t.Fatalf("inspecting the network %s: %v\n%s", name, err, strings.TrimSpace(string(out)))
	}
	for _, line := range strings.Split(string(out), "\n") {
		prefix, err := netip.ParsePrefix(strings.TrimSpace(line))
		if err != nil || !prefix.Addr().Is4() {
			continue
		}
		return prefix.Masked().Addr().Next().String()
	}
	t.Fatalf("network %s has no IPv4 subnet:\n%s", name, out)
	return ""
}

func egressAssertNoDNS(t *testing.T, c *harness.Cluster, node string) {
	t.Helper()
	lookup := []string{"timeout", "3", "getent", "hosts", "example.com"}
	res := c.Node(node).Exec(t, lookup, nil)
	if res.ExitCode == 0 {
		t.Errorf("%s resolved example.com although the topology must have no DNS: %s", node, strings.TrimSpace(res.Stdout))
	}
}

// TestInfraNoNetworkResidue checks on its own that a routed project leaves no
// docker network behind after Down.
func TestInfraNoNetworkResidue(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoNAT)
	prefix := egressProjectPrefix(t, c)

	c.Down()
	egressAssertNoProjectNetworks(t, prefix, "after Down")
}

func egressProjectPrefix(t *testing.T, c *harness.Cluster) string {
	t.Helper()
	prefix := c.Project() + "_"
	for _, name := range egressDockerNetworks(t) {
		if strings.HasPrefix(name, prefix) {
			return prefix
		}
	}
	t.Fatalf("no docker network starts with the project prefix %q", prefix)
	return ""
}

func egressDockerNetworks(t *testing.T) []string {
	t.Helper()
	out, err := exec.Command("docker", "network", "ls", "--format", "{{.Name}}").CombinedOutput()
	if err != nil {
		t.Fatalf("listing docker networks: %v: %s", err, strings.TrimSpace(string(out)))
	}
	var names []string
	for _, line := range strings.Split(string(out), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			names = append(names, line)
		}
	}
	return names
}

func egressHostRoutes(t *testing.T) map[netip.Prefix]string {
	t.Helper()
	dests := map[netip.Prefix]string{}
	for _, args := range [][]string{{"route", "show"}, {"-6", "route", "show"}} {
		out, err := exec.Command("ip", args...).CombinedOutput()
		if err != nil {
			if args[0] == "-6" {
				t.Logf("reading the host's IPv6 routes: %v", err)
				continue
			}
			t.Fatalf("reading the host's routes: %v: %s", err, strings.TrimSpace(string(out)))
		}
		for _, line := range strings.Split(string(out), "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			fields := strings.Fields(line)
			dst := fields[0]
			switch dst {
			case "blackhole", "unreachable", "prohibit", "throw":
				if len(fields) < 2 {
					continue
				}
				dst = fields[1]
			}
			if dst == "default" {
				continue
			}
			prefix, err := netip.ParsePrefix(dst)
			if err != nil {
				continue
			}
			dests[prefix] = line
		}
	}
	return dests
}

func egressAssertNoForbiddenRoutes(t *testing.T, before, after map[netip.Prefix]string, when string) {
	t.Helper()
	for prefix, line := range after {
		if _, ok := before[prefix]; ok {
			continue
		}
		for _, forbidden := range egressForbiddenPrefixes {
			if prefix.Overlaps(forbidden) {
				t.Errorf("%s: the project added the host route %q, which overlaps the k8s network %s", when, line, forbidden)
			}
		}
	}
}

func egressAssertNoProjectNetworks(t *testing.T, prefix, when string) {
	t.Helper()
	for _, name := range egressDockerNetworks(t) {
		if strings.HasPrefix(name, prefix) {
			t.Errorf("%s: the docker network %s remains; Down must remove every network of the project", when, name)
		}
	}
}
