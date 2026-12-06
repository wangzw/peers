package harness

import (
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// composeNetworks is the network section of a compose document: each network's
// ipam config subnets.
type composeNetworks struct {
	Networks map[string]struct {
		IPAM struct {
			Config []struct {
				Subnet string `yaml:"subnet"`
			} `yaml:"config"`
		} `yaml:"ipam"`
	} `yaml:"networks"`
}

// composeNetworkPool names the pool each file's IPv4 networks must pin by
// default. The topologies that stand for a private network take /24s from
// 10.213.0.0/16; every other file stands for a routed public network and keeps
// 198.18.0.0/15, which the product treats as globally routable.
func composeNetworkPool(file string) netip.Prefix {
	switch filepath.ToSlash(file) {
	case "flat.yaml", "flatv6.yaml", "relay.yaml", "single.yaml":
		return privateRange
	}
	return routedRange
}

// TestComposeFilesPinSubnets checks that every network of every compose file
// under test/e2e names an IPv4 subnet default: a /24 inside the pool its
// topology stands for (see composeNetworkPool) that no other network names.
// Without one, Docker draws the network's IPv4 subnet from its default address
// pools, and concurrent projects exhaust them.
func TestComposeFilesPinSubnets(t *testing.T) {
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
	sort.Strings(files)

	pinned := map[string]string{}
	for _, file := range files {
		path, err := composeSourcePath(file)
		if err != nil {
			t.Fatalf("locating %s: %v", file, err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", file, err)
		}
		var doc composeNetworks
		if err := yaml.Unmarshal(data, &doc); err != nil {
			t.Fatalf("parsing %s: %v", file, err)
		}
		if len(doc.Networks) == 0 {
			t.Fatalf("%s defines no networks", file)
		}
		names := make([]string, 0, len(doc.Networks))
		for name := range doc.Networks {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			var defaults []netip.Prefix
			for _, config := range doc.Networks[name].IPAM.Config {
				if prefix, ok := composeSubnetDefaultPrefix(config.Subnet); ok && prefix.Addr().Is4() {
					defaults = append(defaults, prefix)
				}
			}
			if len(defaults) == 0 {
				t.Errorf("%s: network %s names no IPv4 ipam subnet, so Docker draws it from its default address pools", file, name)
				continue
			}
			for _, prefix := range defaults {
				if prefix.Bits() != 24 {
					t.Errorf("%s: network %s pins %s; want a /24", file, name, prefix)
				}
				if pool := composeNetworkPool(file); !pool.Contains(prefix.Addr()) {
					t.Errorf("%s: network %s pins %s outside %s, the pool its topology stands for", file, name, prefix, pool)
				}
				if other, ok := pinned[prefix.String()]; ok {
					t.Errorf("%s: network %s pins %s, which %s also pins", file, name, prefix, other)
				}
				pinned[prefix.String()] = file + " " + name
			}
		}
	}
}

// composeSubnetDefaultPrefix returns the subnet a compose expression names when
// no variable is set: a literal, or the default of ${NAME:-default}. A required
// variable names nothing the check can resolve.
func composeSubnetDefaultPrefix(value string) (netip.Prefix, bool) {
	cidr := value
	if strings.HasPrefix(value, "${") && strings.HasSuffix(value, "}") {
		expression := strings.TrimSuffix(strings.TrimPrefix(value, "${"), "}")
		index := strings.Index(expression, ":-")
		if index < 0 {
			return netip.Prefix{}, false
		}
		cidr = expression[index+2:]
	}
	prefix, err := netip.ParsePrefix(cidr)
	if err != nil {
		return netip.Prefix{}, false
	}
	return prefix.Masked(), true
}

// TestTopologySubnetsAreReserved checks that for every compose topology the
// harness starts, the environment it builds sets each subnet variable to a /24
// inside the pool its topology stands for, and that two projects of the same
// file get different subnets: the harness reserves the prefix per project
// instead of leaving Docker to allocate it. A topology that stands for a
// private network takes 10.213.0.0/16; one that stands for a routed public
// network takes 198.18.0.0/15.
func TestTopologySubnetsAreReserved(t *testing.T) {
	withoutDockerNetworks(t)
	cases := []struct {
		file      string
		topo      Topology
		variables []string
		pool      netip.Prefix
	}{
		{"flat.yaml", TopoFlat(2), []string{"FLAT_NET_SUBNET"}, privateRange},
		{"flatv6.yaml", TopoFlatV6, []string{"FLATV6_NET_SUBNET", "FLATV6_VIRT_SUBNET"}, privateRange},
		{"mitm.yaml", TopoMITM, []string{"MITM_WAN_SUBNET", "MITM_LANB_SUBNET", "MITM_LANB2_SUBNET"}, routedRange},
		{"nat.yaml", TopoNAT, []string{"NAT_WAN_SUBNET", "NAT_LANB_SUBNET", "NAT_LANB2_SUBNET"}, routedRange},
		{"portfwd.yaml", TopoPortForward, []string{"PORTFWD_LANA_SUBNET", "PORTFWD_WAN_SUBNET"}, routedRange},
		{"relay.yaml", TopoRelay(2, 1), []string{"RELAY_NET_SUBNET"}, privateRange},
		{"single.yaml", TopoSingle, []string{"SINGLE_NET_SUBNET"}, privateRange},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.file, func(t *testing.T) {
			path, err := composeSourcePath(tc.file)
			if err != nil {
				t.Fatalf("locating %s: %v", tc.file, err)
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading %s: %v", tc.file, err)
			}
			for _, variable := range tc.variables {
				if !strings.Contains(string(data), "${"+variable) {
					t.Errorf("%s names no subnet by %s", tc.file, variable)
				}
			}

			c := &Cluster{t: t, image: "peers-e2e:test"}
			t.Cleanup(c.releaseSubnets)
			seen := map[string]string{}
			for attempt := 1; attempt <= 2; attempt++ {
				env := environmentByName(c.buildEnv(t, tc.topo))
				for _, variable := range tc.variables {
					value, ok := env[variable]
					if !ok {
						t.Fatalf("%s: the harness environment does not set %s, so Docker draws the network's subnet from its default pools", tc.file, variable)
					}
					prefix, err := netip.ParsePrefix(value)
					if err != nil {
						t.Fatalf("%s: %s = %q: %v", tc.file, variable, value, err)
					}
					if !prefix.Addr().Is4() || prefix.Bits() != 24 {
						t.Fatalf("%s: %s = %s; want an IPv4 /24", tc.file, variable, prefix)
					}
					if !tc.pool.Contains(prefix.Addr()) {
						t.Fatalf("%s: %s = %s outside %s, the pool its topology stands for", tc.file, variable, prefix, tc.pool)
					}
					if other, ok := seen[prefix.String()]; ok {
						t.Fatalf("%s: %s got %s, which %s got too; the harness must reserve a new subnet per project", tc.file, variable, prefix, other)
					}
					seen[prefix.String()] = "attempt " + strconv.Itoa(attempt)
				}
			}
		})
	}
}

// environmentByName returns the last value of each variable in an environment
// slice, the value a process receives.
func environmentByName(entries []string) map[string]string {
	env := make(map[string]string, len(entries))
	for _, entry := range entries {
		if i := strings.IndexByte(entry, '='); i > 0 {
			env[entry[:i]] = entry[i+1:]
		}
	}
	return env
}
