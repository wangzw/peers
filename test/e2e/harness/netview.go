package harness

import (
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/node"
)

// NetDirEnv names the directory whose files hold the network view a
// peers_testenv Broker reads instead of the kernel's routes and addresses. A
// container gets the directory at /ctl/net; e2e-node serve puts this variable
// into every child's environment.
const NetDirEnv = node.NetDirEnv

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
	name string
}

// SetNetView writes view into node's net directory, which the node's containers
// read as /ctl/net, replacing every file of the previous view whole. The route
// file must exist before a Broker starts there; every default-route enumeration
// re-reads the files, so a test can change the view while the Broker runs.
func (c *Cluster) SetNetView(t testing.TB, node string, view NetView) {
	t.Helper()
	files, err := renderNetView(view, func(network string) (netViewIface, error) {
		return c.netViewIface(t, node, network), nil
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
// on it. The view never writes if_inet6, so the product reads the container's
// kernel file and keeps filtering by interface, scope and link-local.
func renderNetView(view NetView, resolve func(network string) (netViewIface, error)) (map[string][]byte, error) {
	files := make(map[string][]byte, 3)

	var route strings.Builder
	route.WriteString(procNetRouteHeader)
	if view.Default4 != "" {
		face, err := resolve(view.Default4)
		if err != nil {
			return nil, err
		}
		fmt.Fprintf(&route, "%s\t00000000\t00000000\t0001\t0\t0\t0\t00000000\t0\t0\t0\n", face.name)
	}
	files["route"] = []byte(route.String())

	if view.Default6 != "" {
		face, err := resolve(view.Default6)
		if err != nil {
			return nil, err
		}
		files["ipv6_route"] = []byte(fmt.Sprintf(
			"%s 00 %s 00 %s 00000000 00000000 00000000 00000000 %s\n",
			zeroHex32, zeroHex32, zeroHex32, face.name))
	}

	var addrs strings.Builder
	networks := make([]string, 0, len(view.Addrs4))
	for network := range view.Addrs4 {
		networks = append(networks, network)
	}
	sort.Strings(networks)
	for _, network := range networks {
		face, err := resolve(network)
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

// writeNetViewFiles writes each file atomically. It writes ifaddrs, then
// ipv6_route, then route, and removes ipv6_route before if_inet6: the file the
// product reads first changes last, and a reader never pairs a removed IPv6
// route with a stale address list.
func writeNetViewFiles(t testing.TB, dir string, files map[string][]byte) {
	t.Helper()
	for _, name := range []string{"ifaddrs", "ipv6_route", "route"} {
		data, ok := files[name]
		if !ok {
			continue
		}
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
func (c *Cluster) netViewIface(t testing.TB, node, network string) netViewIface {
	t.Helper()
	return netViewIface{name: c.iface(t, node, network)}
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
