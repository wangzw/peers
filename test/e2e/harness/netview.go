package harness

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// NetDirEnv names the directory whose files hold the network view a
// peers_testenv Broker reads instead of the kernel's routes and addresses. A
// container gets the directory at /ctl/net; e2e-node serve puts this variable
// into every child's environment.
const NetDirEnv = "PEERS_TEST_NET_DIR"

// procNetRouteHeader is the first line of /proc/net/route. The product skips a
// line whose first field is "Iface"; an empty view is this header and no default
// route.
const procNetRouteHeader = "Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT\n"

// zeroHex32 is a zero IPv6 address or prefix in /proc/net/ipv6_route's hex form.
const zeroHex32 = "00000000000000000000000000000000"

// NetView is the network view one node's testenv Broker reads instead of the
// kernel's. Default4 and Default6 name the networks whose interfaces carry the
// IPv4 and IPv6 default routes; Addrs4 replaces the IPv4 addresses of the
// interfaces of the named networks. An empty NetView has no default route and
// no address override.
type NetView struct {
	Default4 string
	Default6 string
	Addrs4   map[string][]netip.Prefix
}

// netViewIface is one network's interface as the renderer needs it.
type netViewIface struct {
	name  string
	index int
	ipv6  []netip.Prefix
}

// SetNetView writes view into node's net directory, which the node's containers
// read as /ctl/net, replacing every file of the previous view whole. A view
// written this way is read by the next default-route enumeration, so it must be
// set before any Broker that should see it starts.
func (c *Cluster) SetNetView(t testing.TB, node string, view NetView) {
	t.Helper()
	files, err := renderNetView(view, func(network string, needIPv6 bool) (netViewIface, error) {
		return c.netViewIface(t, node, network, needIPv6), nil
	})
	if err != nil {
		t.Fatalf("harness: node %s: rendering the network view: %v", node, err)
	}

	dir := filepath.Join(c.CTLDir(t, node), "net")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("harness: node %s: creating %s: %v", node, dir, err)
	}
	writeNetViewFiles(t, dir, files)

	c.mu.Lock()
	if c.netViews == nil {
		c.netViews = map[string]NetView{}
	}
	c.netViews[node] = cloneNetView(view)
	c.mu.Unlock()
}

// NetViewOf returns the view last written for node, or the empty view when none
// was written.
func (c *Cluster) NetViewOf(node string) NetView {
	c.mu.Lock()
	defer c.mu.Unlock()
	return cloneNetView(c.netViews[node])
}

// SelfAdvertise returns a configuration fragment that makes a Broker advertise
// its address on network. It is for a node without the testenv injection point,
// such as one on an older release: with no kernel default route, that Broker has
// no address to show of its own.
func (c *Cluster) SelfAdvertise(node, network string) string {
	return fmt.Sprintf("broker:\n  advertise: %q\n", c.Addr(node, network))
}

func cloneNetView(view NetView) NetView {
	cloned := NetView{Default4: view.Default4, Default6: view.Default6}
	if view.Addrs4 != nil {
		cloned.Addrs4 = make(map[string][]netip.Prefix, len(view.Addrs4))
		for network, prefixes := range view.Addrs4 {
			cloned.Addrs4[network] = append([]netip.Prefix(nil), prefixes...)
		}
	}
	return cloned
}

// renderNetView renders the view's files in the formats the product parses.
// resolve maps a network name to the interface that carries the node's address
// on it; needIPv6 asks for the interface's index and global IPv6 addresses,
// which only an IPv6 default route needs.
func renderNetView(view NetView, resolve func(network string, needIPv6 bool) (netViewIface, error)) (map[string][]byte, error) {
	files := make(map[string][]byte, 4)

	var route strings.Builder
	route.WriteString(procNetRouteHeader)
	if view.Default4 != "" {
		face, err := resolve(view.Default4, false)
		if err != nil {
			return nil, err
		}
		fmt.Fprintf(&route, "%s\t00000000\t00000000\t0001\t0\t0\t0\t00000000\t0\t0\t0\n", face.name)
	}
	files["route"] = []byte(route.String())

	if view.Default6 != "" {
		face, err := resolve(view.Default6, true)
		if err != nil {
			return nil, err
		}
		files["ipv6_route"] = []byte(fmt.Sprintf(
			"%s 00 %s 00 %s 00000000 00000000 00000000 00000000 %s\n",
			zeroHex32, zeroHex32, zeroHex32, face.name))
		var inet6 strings.Builder
		for _, prefix := range face.ipv6 {
			addr := prefix.Addr().As16()
			fmt.Fprintf(&inet6, "%s %x %x 00 00 %s\n", hex.EncodeToString(addr[:]), face.index, prefix.Bits(), face.name)
		}
		files["if_inet6"] = []byte(inet6.String())
	}

	var addrs strings.Builder
	networks := make([]string, 0, len(view.Addrs4))
	for network := range view.Addrs4 {
		networks = append(networks, network)
	}
	sort.Strings(networks)
	for _, network := range networks {
		face, err := resolve(network, false)
		if err != nil {
			return nil, err
		}
		for _, prefix := range view.Addrs4[network] {
			if !prefix.Addr().Is4() {
				return nil, fmt.Errorf("Addrs4[%q]: %s is not an IPv4 prefix", network, prefix)
			}
			fmt.Fprintf(&addrs, "%s %s\n", face.name, prefix)
		}
	}
	files["ifaddrs"] = []byte(addrs.String())

	return files, nil
}

// writeNetViewFiles writes each file atomically and removes the IPv6 files a
// view without an IPv6 default route does not set, so a rewrite never leaves a
// route from the previous view behind.
func writeNetViewFiles(t testing.TB, dir string, files map[string][]byte) {
	t.Helper()
	for name, data := range files {
		path := filepath.Join(dir, name)
		tmp, err := os.CreateTemp(dir, "."+name+".*")
		if err != nil {
			t.Fatalf("harness: creating a temporary %s in %s: %v", name, dir, err)
		}
		_, writeErr := tmp.Write(data)
		closeErr := tmp.Close()
		if writeErr != nil || closeErr != nil {
			_ = os.Remove(tmp.Name())
			t.Fatalf("harness: writing %s in %s: %v", name, dir, errors.Join(writeErr, closeErr))
		}
		if err := os.Chmod(tmp.Name(), 0o644); err != nil {
			_ = os.Remove(tmp.Name())
			t.Fatalf("harness: setting the mode of %s: %v", tmp.Name(), err)
		}
		if err := os.Rename(tmp.Name(), path); err != nil {
			_ = os.Remove(tmp.Name())
			t.Fatalf("harness: replacing %s: %v", path, err)
		}
	}
	for _, name := range []string{"ipv6_route", "if_inet6"} {
		if _, ok := files[name]; ok {
			continue
		}
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("harness: removing the stale %s in %s: %v", name, dir, err)
		}
	}
}

// netViewIface resolves the interface that carries node's address on network.
// It runs read-only commands as the node's own account.
func (c *Cluster) netViewIface(t testing.TB, node, network string, needIPv6 bool) netViewIface {
	t.Helper()
	name := c.iface(t, node, network)
	face := netViewIface{name: name}
	if needIPv6 {
		face.index, face.ipv6 = c.ipv6Addresses(t, node, name, c.Addr6(node, network))
	}
	return face
}

// iface returns the interface that carries node's IPv4 address on network.
func (c *Cluster) iface(t testing.TB, node, network string) string {
	t.Helper()
	addr := c.Addr(node, network)
	res := c.Node(node).Exec(t, []string{"ip", "-o", "-4", "addr", "show", "to", addr}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("harness: node %s: finding the interface carrying %s: exit %d: %s", node, addr, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	fields := strings.Fields(res.Stdout)
	if len(fields) < 2 {
		t.Fatalf("harness: node %s: no interface carries %s: %q", node, addr, res.Stdout)
	}
	return strings.TrimSuffix(fields[1], ":")
}

// ipv6Addresses returns the index of iface and its global IPv6 prefixes, and
// fails unless want is one of them.
func (c *Cluster) ipv6Addresses(t testing.TB, node, iface, want string) (int, []netip.Prefix) {
	t.Helper()
	res := c.Node(node).Exec(t, []string{"ip", "-o", "-6", "addr", "show", "dev", iface}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("harness: node %s: listing the IPv6 addresses of %s: exit %d: %s", node, iface, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	wantAddr, err := netip.ParseAddr(want)
	if err != nil {
		t.Fatalf("harness: node %s: %q is not an IPv6 address", node, want)
	}

	index := 0
	var prefixes []netip.Prefix
	found := false
	for _, line := range strings.Split(res.Stdout, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 6 || fields[2] != "inet6" {
			continue
		}
		if scopeField(fields) != "global" {
			continue
		}
		prefix, err := netip.ParsePrefix(fields[3])
		if err != nil {
			t.Fatalf("harness: node %s: parsing %q: %v", node, fields[3], err)
		}
		if idx, err := strconv.Atoi(strings.TrimSuffix(fields[0], ":")); err == nil {
			index = idx
		}
		prefixes = append(prefixes, prefix)
		if prefix.Addr().Unmap() == wantAddr.Unmap() {
			found = true
		}
	}
	if !found {
		t.Fatalf("harness: node %s: no global IPv6 address %s on %s: %q", node, want, iface, res.Stdout)
	}
	return index, prefixes
}

// scopeField returns the value after "scope" on one ip address line.
func scopeField(fields []string) string {
	for i, field := range fields {
		if field == "scope" && i+1 < len(fields) {
			return fields[i+1]
		}
	}
	return ""
}
