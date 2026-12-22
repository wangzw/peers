package harness

import (
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// routedRange is the only address range the routed topologies may use: it
// avoids both Docker's default pools and this host's k8s networks.
var routedRange = netip.MustParsePrefix("198.18.0.0/15")

// privateRange is the range the topologies that stand for a private network
// may use. The product treats 198.18.0.0/15 as globally routable, because it is
// outside netip's private ranges, so a private topology on it would turn on
// checks a private address skips.
var privateRange = netip.MustParsePrefix("10.213.0.0/16")

// TestRoutedSubnetBlocks checks that consecutive allocations are disjoint /24s inside 198.18.0.0/15, with two blocks taken before either cleanup runs.
func TestRoutedSubnetBlocks(t *testing.T) {
	withoutDockerNetworks(t)
	seen := map[string]bool{}
	for _, block := range [][3]string{allocRoutedSubnets(t), allocRoutedSubnets(t)} {
		for _, cidr := range block {
			prefix, err := netip.ParsePrefix(cidr)
			if err != nil {
				t.Fatalf("allocRoutedSubnets returned %q: %v", cidr, err)
			}
			if prefix.Bits() != 24 {
				t.Fatalf("allocRoutedSubnets returned %q; want a /24", cidr)
			}
			if !routedRange.Contains(prefix.Addr()) {
				t.Fatalf("allocRoutedSubnets returned %q outside %s", cidr, routedRange)
			}
			if seen[cidr] {
				t.Fatalf("allocRoutedSubnets returned %q twice", cidr)
			}
			seen[cidr] = true
		}
	}
}

// TestRoutedComposeSubnets checks the defaults in the three routed compose files: every subnet lies inside 198.18.0.0/15 and no two defaults share a subnet.
func TestRoutedComposeSubnets(t *testing.T) {
	var all []string
	for _, file := range []string{"nat.yaml", "portfwd.yaml", "mitm.yaml"} {
		path, err := composeSourcePath(file)
		if err != nil {
			t.Fatalf("locating %s: %v", file, err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", file, err)
		}
		var doc struct {
			Networks map[string]struct {
				IPAM struct {
					Config []struct {
						Subnet string `yaml:"subnet"`
					} `yaml:"config"`
				} `yaml:"ipam"`
			} `yaml:"networks"`
		}
		if err := yaml.Unmarshal(data, &doc); err != nil {
			t.Fatalf("parsing %s: %v", file, err)
		}
		if len(doc.Networks) == 0 {
			t.Fatalf("%s defines no networks", file)
		}
		for name, network := range doc.Networks {
			if len(network.IPAM.Config) != 1 {
				t.Fatalf("%s: network %s has %d ipam configs; want 1", file, name, len(network.IPAM.Config))
			}
			cidr := composeSubnetDefault(t, file, name, network.IPAM.Config[0].Subnet)
			prefix, err := netip.ParsePrefix(cidr)
			if err != nil {
				t.Fatalf("%s: network %s: %v", file, name, err)
			}
			if prefix.Bits() != 24 {
				t.Fatalf("%s: network %s uses %q; want a /24", file, name, cidr)
			}
			if !routedRange.Contains(prefix.Addr()) {
				t.Fatalf("%s: network %s uses %q outside %s", file, name, cidr, routedRange)
			}
			all = append(all, cidr)
		}
	}
	seen := map[string]bool{}
	for _, cidr := range all {
		if seen[cidr] {
			t.Fatalf("two routed networks use the same subnet %q", cidr)
		}
		seen[cidr] = true
	}
}

// TestComposeNetworksIsolated checks that every compose file keeps its
// containers on internal networks whose host-side gateway Docker does not
// offer: internal: true, gateway_mode_ipv4 isolated, gateway_mode_ipv6
// isolated when the network is IPv6-enabled, no routed gateway mode, no service
// sysctls, no network_mode, and every service on a declared non-empty network.
// It also rejects an ipam gateway or aux_addresses, since the system egress
// check treats an unowned first address as the host's when no gateway is
// named. On a topology with a router, hostA and hostB must share no network:
// the router is the only path between them. It reads every compose file under
// test/e2e/compose and test/e2e/compose/system, so a new file is covered
// without an edit.
func TestComposeNetworksIsolated(t *testing.T) {
	dir, err := composeSourcePath("")
	if err != nil {
		t.Fatalf("locating the compose directory: %v", err)
	}
	var files []string
	for _, sub := range []string{"", "system"} {
		entries, err := os.ReadDir(filepath.Join(dir, sub))
		if err != nil {
			t.Fatalf("reading %s: %v", filepath.Join(dir, sub), err)
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			switch filepath.Ext(entry.Name()) {
			case ".yaml", ".yml":
				files = append(files, filepath.Join(sub, entry.Name()))
			}
		}
	}
	if len(files) == 0 {
		t.Fatal("no compose files found")
	}
	for _, file := range files {
		file := file
		t.Run(filepath.ToSlash(file), func(t *testing.T) {
			path, err := composeSourcePath(file)
			if err != nil {
				t.Fatalf("locating %s: %v", file, err)
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading %s: %v", file, err)
			}
			var doc struct {
				Services map[string]struct {
					Sysctls     map[string]any `yaml:"sysctls"`
					NetworkMode string         `yaml:"network_mode"`
					Networks    yaml.Node      `yaml:"networks"`
				} `yaml:"services"`
				Networks map[string]struct {
					Internal   bool              `yaml:"internal"`
					EnableIPv6 bool              `yaml:"enable_ipv6"`
					DriverOpts map[string]string `yaml:"driver_opts"`
					IPAM       struct {
						Config []struct {
							Gateway      string            `yaml:"gateway"`
							AuxAddresses map[string]string `yaml:"aux_addresses"`
						} `yaml:"config"`
					} `yaml:"ipam"`
				} `yaml:"networks"`
			}
			if err := yaml.Unmarshal(data, &doc); err != nil {
				t.Fatalf("parsing %s: %v", file, err)
			}
			if len(doc.Networks) == 0 {
				t.Fatalf("%s defines no networks", file)
			}
			for name, network := range doc.Networks {
				if !network.Internal {
					t.Errorf("%s: network %s is not internal", file, name)
				}
				if got := network.DriverOpts["com.docker.network.bridge.gateway_mode_ipv4"]; got != "isolated" {
					t.Errorf("%s: network %s has gateway_mode_ipv4 = %q; want isolated", file, name, got)
				}
				if network.EnableIPv6 {
					if got := network.DriverOpts["com.docker.network.bridge.gateway_mode_ipv6"]; got != "isolated" {
						t.Errorf("%s: network %s has gateway_mode_ipv6 = %q; want isolated", file, name, got)
					}
				}
				for option, value := range network.DriverOpts {
					if value == "routed" {
						t.Errorf("%s: network %s uses routed gateway mode in %s", file, name, option)
					}
				}
				for _, config := range network.IPAM.Config {
					if config.Gateway != "" {
						t.Errorf("%s: network %s names ipam gateway %q", file, name, config.Gateway)
					}
					if len(config.AuxAddresses) != 0 {
						t.Errorf("%s: network %s names ipam aux_addresses %v", file, name, config.AuxAddresses)
					}
				}
			}
			for name, service := range doc.Services {
				if len(service.Sysctls) != 0 {
					t.Errorf("%s: service %s sets sysctls", file, name)
				}
				if service.NetworkMode != "" {
					t.Errorf("%s: service %s uses network_mode %q", file, name, service.NetworkMode)
				}
				networks, err := composeServiceNetworks(service.Networks)
				if err != nil {
					t.Errorf("%s: service %s: %v", file, name, err)
					continue
				}
				if len(networks) == 0 {
					t.Errorf("%s: service %s lists no networks, so it would join the default network", file, name)
				}
				for _, network := range networks {
					if _, ok := doc.Networks[network]; !ok {
						t.Errorf("%s: service %s references network %s, which the file does not declare", file, name, network)
					}
				}
			}
			if _, routed := doc.Services["router"]; routed {
				hostA, hostB := doc.Services["hostA"], doc.Services["hostB"]
				aNets, err := composeServiceNetworks(hostA.Networks)
				if err != nil {
					t.Fatalf("%s: service hostA: %v", file, err)
				}
				bNets, err := composeServiceNetworks(hostB.Networks)
				if err != nil {
					t.Fatalf("%s: service hostB: %v", file, err)
				}
				for _, network := range aNets {
					for _, other := range bNets {
						if network == other {
							t.Errorf("%s: hostA and hostB share network %s; the router must be their only path", file, network)
						}
					}
				}
			}
		})
	}
}

// composeServiceNetworks returns the network names a service lists, in either
// the short list or the long mapping form compose accepts.
func composeServiceNetworks(node yaml.Node) ([]string, error) {
	switch node.Kind {
	case 0:
		return nil, nil
	case yaml.SequenceNode:
		var names []string
		if err := node.Decode(&names); err != nil {
			return nil, err
		}
		return names, nil
	case yaml.MappingNode:
		var networks map[string]any
		if err := node.Decode(&networks); err != nil {
			return nil, err
		}
		names := make([]string, 0, len(networks))
		for name := range networks {
			names = append(names, name)
		}
		sort.Strings(names)
		return names, nil
	default:
		return nil, fmt.Errorf("networks has YAML kind %d", node.Kind)
	}
}

// composeSubnetDefault returns the fallback of a compose subnet expression such
// as ${NAT_WAN_SUBNET:-198.18.0.0/24}.
func composeSubnetDefault(t *testing.T, file, network, value string) string {
	t.Helper()
	if !strings.HasPrefix(value, "${") || !strings.HasSuffix(value, "}") {
		return value
	}
	expression := strings.TrimSuffix(strings.TrimPrefix(value, "${"), "}")
	index := strings.Index(expression, ":-")
	if index < 0 {
		t.Fatalf("%s: network %s uses %q without a default", file, network, value)
	}
	return expression[index+2:]
}

func TestPublicAddr2RejectsEveryNodeButHostA(t *testing.T) {
	c := &Cluster{t: t, topology: TopoNAT}
	if _, err := c.publicAddr2("hostB", "17443"); err == nil {
		t.Fatal("publicAddr2 accepted hostB; only hostA has a path to the second forwarded address")
	}
	if _, err := c.publicAddr2("router", "17443"); err == nil {
		t.Fatal("publicAddr2 accepted the router; only hostA has a path to the second forwarded address")
	}

	mitm := &Cluster{t: t, topology: TopoMITM}
	if _, err := mitm.publicAddr2("hostA", "17443"); err == nil {
		t.Fatal("publicAddr2 accepted TopoMITM; only the NAT topology has a second forwarded address")
	}
}

// readFlatCompose reads the services and networks of flat.yaml.
func readFlatCompose(t *testing.T) relayComposeDoc {
	t.Helper()
	path, err := composeSourcePath("flat.yaml")
	if err != nil {
		t.Fatalf("locating flat.yaml: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading flat.yaml: %v", err)
	}
	var doc relayComposeDoc
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("parsing flat.yaml: %v", err)
	}
	return doc
}

// TestFlatComposeProfilesSelectTheTopoFlatNodes checks that the profile a
// TopoFlat starts with selects exactly the nodes it names, at every size from 2
// to 7.
func TestFlatComposeProfilesSelectTheTopoFlatNodes(t *testing.T) {
	doc := readFlatCompose(t)
	for n := 2; n <= 7; n++ {
		n := n
		t.Run(fmt.Sprintf("hosts=%d", n), func(t *testing.T) {
			topo := TopoFlat(n)
			active := map[string]bool{}
			for _, profile := range strings.Split(topo.env["COMPOSE_PROFILES"], ",") {
				if profile != "" {
					active[profile] = true
				}
			}
			var selected []string
			for service, def := range doc.Services {
				if len(def.Profiles) == 0 || anyProfileActive(active, def.Profiles) {
					selected = append(selected, service)
				}
			}
			sort.Strings(selected)
			want := append([]string(nil), topo.nodes...)
			sort.Strings(want)
			if !slices.Equal(selected, want) {
				t.Fatalf("COMPOSE_PROFILES=%q selects %v, want %v", topo.env["COMPOSE_PROFILES"], selected, want)
			}
		})
	}
}

// TestTopoFlatPanicsOutsideTheRange checks that TopoFlat panics for fewer than
// 2 or more than 7 hosts.
func TestTopoFlatPanicsOutsideTheRange(t *testing.T) {
	for _, n := range []int{1, 8} {
		n := n
		t.Run(fmt.Sprintf("hosts=%d", n), func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatalf("TopoFlat(%d) did not panic", n)
				}
			}()
			TopoFlat(n)
		})
	}
}
