//go:build peers_testenv && linux

package config

import (
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const netDirRouteHeader = "Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT\n"

func netDirRouteDefault(ifname string, metric int) string {
	return fmt.Sprintf("%s\t00000000\t0100000A\t0003\t0\t0\t%d\t00000000\t0\t0\t0\n", ifname, metric)
}

func netDirIPv6RouteDefault(ifname string, metric int) string {
	zero := strings.Repeat("0", 32)
	return fmt.Sprintf("%s 00 %s 00 %s %08x 00000001 00000000 00000001 %s\n", zero, zero, zero, metric, ifname)
}

func netDirIfInet6(ifname, addr string) string {
	return fmt.Sprintf("%x 02 40 00 00 %s\n", []byte(net.ParseIP(addr).To16()), ifname)
}

func writeNetDirFile(t *testing.T, dir, name, data string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// installNetDirForTest points the package variables at a fresh net directory
// for one test and restores them afterwards. baseRead and baseAddrs, when not
// nil, stand in for the kernel the way a redirected path would see it.
func installNetDirForTest(t *testing.T, dir string, baseRead func(string) ([]byte, error), baseAddrs func(string) ([]net.Addr, error)) {
	t.Helper()
	oldRead, oldAddrs := routeReadFile, routeInterfaceAddrs
	t.Cleanup(func() { routeReadFile, routeInterfaceAddrs = oldRead, oldAddrs })
	routeReadFile = os.ReadFile
	routeInterfaceAddrs = interfaceAddresses
	if baseRead != nil {
		routeReadFile = baseRead
	}
	if baseAddrs != nil {
		routeInterfaceAddrs = baseAddrs
	}
	installNetDir(dir)
}

func requireAddrs(t *testing.T, got []netip.Addr, want ...string) {
	t.Helper()
	expected := make([]netip.Addr, len(want))
	for i, s := range want {
		expected[i] = netip.MustParseAddr(s)
	}
	if len(got) != len(expected) {
		t.Fatalf("addresses = %v, want %v", got, expected)
	}
	for i := range expected {
		if got[i] != expected[i] {
			t.Fatalf("addresses = %v, want %v", got, expected)
		}
	}
}

// TestNetDirRedirectsRouteTables checks that the route tables, the IPv6
// interface table and the IPv4 addresses come from the directory, and that a
// rewritten file changes the next enumeration without reinstalling the hook.
func TestNetDirRedirectsRouteTables(t *testing.T) {
	dir := t.TempDir()
	writeNetDirFile(t, dir, "route", netDirRouteHeader+netDirRouteDefault("eth0", 0))
	writeNetDirFile(t, dir, "ipv6_route", netDirIPv6RouteDefault("eth0", 0))
	writeNetDirFile(t, dir, "if_inet6", netDirIfInet6("eth0", "2001:db8::20"))
	writeNetDirFile(t, dir, "ifaddrs", "eth0 192.0.2.20/24\n")
	installNetDirForTest(t, dir, nil, nil)

	got, err := defaultRouteAddresses()
	if err != nil {
		t.Fatalf("defaultRouteAddresses: %v", err)
	}
	requireAddrs(t, got, "192.0.2.20", "2001:db8::20")

	writeNetDirFile(t, dir, "route", netDirRouteHeader+netDirRouteDefault("eth1", 0))
	writeNetDirFile(t, dir, "ipv6_route", netDirIPv6RouteDefault("eth1", 0))
	writeNetDirFile(t, dir, "if_inet6", netDirIfInet6("eth1", "2001:db8::30"))
	writeNetDirFile(t, dir, "ifaddrs", "eth0 192.0.2.20/24\neth1 192.0.2.30/24\n")

	got, err = defaultRouteAddresses()
	if err != nil {
		t.Fatalf("defaultRouteAddresses after the rewrite: %v", err)
	}
	requireAddrs(t, got, "192.0.2.30", "2001:db8::30")

	// A malformed override file is an enumeration error, never a fallback to
	// the kernel's view.
	writeNetDirFile(t, dir, "route", "eth0 00000000\n")
	if _, err := defaultRouteAddresses(); err == nil || !strings.Contains(err.Error(), "cannot parse /proc/net/route") {
		t.Fatalf("malformed route file: error = %v, want a parse error", err)
	}

	// An unreadable override file is an enumeration error too.
	if err := os.Remove(filepath.Join(dir, "route")); err != nil {
		t.Fatalf("remove route: %v", err)
	}
	if err := os.Mkdir(filepath.Join(dir, "route"), 0o755); err != nil {
		t.Fatalf("replace route with a directory: %v", err)
	}
	if _, err := defaultRouteAddresses(); err == nil || !strings.Contains(err.Error(), "cannot read /proc/net/route") {
		t.Fatalf("unreadable route file: error = %v, want a read error", err)
	}
}

// TestNetDirIfaddrsOverridesNamedInterfaceOnly checks that a listed interface
// takes the file's addresses while an unlisted one keeps the reader's.
func TestNetDirIfaddrsOverridesNamedInterfaceOnly(t *testing.T) {
	dir := t.TempDir()
	writeNetDirFile(t, dir, "ifaddrs", "listed0 192.0.2.5/24\n")
	baseAddrs := func(string) ([]net.Addr, error) {
		return []net.Addr{
			&net.IPNet{IP: net.ParseIP("203.0.113.9").To4(), Mask: net.CIDRMask(24, 32)},
		}, nil
	}
	installNetDirForTest(t, dir, nil, baseAddrs)

	got, err := routeInterfaceAddrs("listed0")
	if err != nil {
		t.Fatalf("routeInterfaceAddrs(listed0): %v", err)
	}
	if len(got) != 1 || got[0].String() != "192.0.2.5/24" {
		t.Fatalf("listed0 addresses = %v, want [192.0.2.5/24]", got)
	}

	got, err = routeInterfaceAddrs("base0")
	if err != nil {
		t.Fatalf("routeInterfaceAddrs(base0): %v", err)
	}
	if len(got) != 1 || got[0].String() != "203.0.113.9/24" {
		t.Fatalf("base0 addresses = %v, want the underlying reader's [203.0.113.9/24]", got)
	}

	writeNetDirFile(t, dir, "ifaddrs", "listed0 not-a-cidr\n")
	if _, err := routeInterfaceAddrs("listed0"); err == nil {
		t.Fatal("a malformed ifaddrs file was accepted")
	}

	// A directory without ifaddrs overrides no interface.
	if err := os.Remove(filepath.Join(dir, "ifaddrs")); err != nil {
		t.Fatalf("remove ifaddrs: %v", err)
	}
	got, err = routeInterfaceAddrs("listed0")
	if err != nil {
		t.Fatalf("routeInterfaceAddrs(listed0) without ifaddrs: %v", err)
	}
	if len(got) != 1 || got[0].String() != "203.0.113.9/24" {
		t.Fatalf("listed0 addresses without ifaddrs = %v, want the underlying reader's [203.0.113.9/24]", got)
	}
}

// TestNetDirMissingIPv6RouteMeansNone checks that an absent ipv6_route means no
// IPv6 default route with no error, and that an absent if_inet6 falls through
// to the reader underneath.
func TestNetDirMissingIPv6RouteMeansNone(t *testing.T) {
	dir := t.TempDir()
	writeNetDirFile(t, dir, "route", netDirRouteHeader+netDirRouteDefault("eth0", 0))
	writeNetDirFile(t, dir, "ifaddrs", "eth0 192.0.2.20/24\n")
	// The reader underneath serves a default route on another interface, so
	// reading it when the directory has no ipv6_route would add an address the
	// view does not name.
	baseRead := func(name string) ([]byte, error) {
		switch name {
		case "/proc/net/ipv6_route":
			return []byte(netDirIPv6RouteDefault("kernel6", 0)), nil
		case "/proc/net/if_inet6":
			return []byte(netDirIfInet6("kernel6", "2001:db8::99") + netDirIfInet6("eth0", "2001:db8::20")), nil
		}
		return nil, os.ErrNotExist
	}
	installNetDirForTest(t, dir, baseRead, nil)

	got, err := defaultRouteAddresses()
	if err != nil {
		t.Fatalf("defaultRouteAddresses without ipv6_route: %v", err)
	}
	requireAddrs(t, got, "192.0.2.20")

	writeNetDirFile(t, dir, "ipv6_route", netDirIPv6RouteDefault("eth0", 0))
	got, err = defaultRouteAddresses()
	if err != nil {
		t.Fatalf("defaultRouteAddresses without if_inet6: %v", err)
	}
	requireAddrs(t, got, "192.0.2.20", "2001:db8::20")
}

// TestNetDirOverrideErrors checks that each malformed or unreadable override
// file is an enumeration error rather than a fallback to the kernel's view.
func TestNetDirOverrideErrors(t *testing.T) {
	base := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		writeNetDirFile(t, dir, "route", netDirRouteHeader+netDirRouteDefault("eth0", 0))
		writeNetDirFile(t, dir, "ifaddrs", "eth0 192.0.2.20/24\n")
		return dir
	}

	t.Run("ifaddrs wrong field count", func(t *testing.T) {
		dir := base(t)
		writeNetDirFile(t, dir, "ifaddrs", "eth0 192.0.2.20/24 extra\n")
		installNetDirForTest(t, dir, nil, nil)
		if _, err := defaultRouteAddresses(); err == nil {
			t.Fatal("an ifaddrs line with three fields was accepted")
		}
	})

	t.Run("ifaddrs IPv6 CIDR", func(t *testing.T) {
		dir := base(t)
		writeNetDirFile(t, dir, "ifaddrs", "eth0 2001:db8::20/64\n")
		installNetDirForTest(t, dir, nil, nil)
		if _, err := defaultRouteAddresses(); err == nil {
			t.Fatal("an IPv6 address in ifaddrs was accepted")
		}
	})

	t.Run("if_inet6 read error", func(t *testing.T) {
		dir := base(t)
		writeNetDirFile(t, dir, "ipv6_route", netDirIPv6RouteDefault("eth0", 0))
		// A directory in place of the override file exists but cannot be read;
		// the error must come from the override, not from the base reader.
		if err := os.Mkdir(filepath.Join(dir, "if_inet6"), 0o755); err != nil {
			t.Fatalf("replace if_inet6 with a directory: %v", err)
		}
		installNetDirForTest(t, dir, nil, nil)
		if _, err := defaultRouteAddresses(); err == nil {
			t.Fatal("an unreadable if_inet6 was accepted")
		}
	})

	t.Run("ipv6_route unreadable", func(t *testing.T) {
		dir := base(t)
		if err := os.Mkdir(filepath.Join(dir, "ipv6_route"), 0o755); err != nil {
			t.Fatalf("replace ipv6_route with a directory: %v", err)
		}
		installNetDirForTest(t, dir, nil, nil)
		if _, err := defaultRouteAddresses(); err == nil {
			t.Fatal("an unreadable ipv6_route was accepted")
		}
	})
}

// TestNetDirEmptyMeansNoHook checks that an empty PEERS_TEST_NET_DIR leaves
// the real reader and interface lookup in place.
func TestNetDirEmptyMeansNoHook(t *testing.T) {
	if dir := os.Getenv(netDirEnv); dir != "" {
		t.Skipf("%s=%q was set at process start, so the hook is installed", netDirEnv, dir)
	}
	if got, want := reflect.ValueOf(routeReadFile).Pointer(), reflect.ValueOf(os.ReadFile).Pointer(); got != want {
		t.Fatal("routeReadFile is not os.ReadFile with an empty PEERS_TEST_NET_DIR")
	}
	if got, want := reflect.ValueOf(routeInterfaceAddrs).Pointer(), reflect.ValueOf(interfaceAddresses).Pointer(); got != want {
		t.Fatal("routeInterfaceAddrs is not interfaceAddresses with an empty PEERS_TEST_NET_DIR")
	}
}

// TestNetDirRelativePathPanics checks that a relative directory is refused by
// the installation function the init calls.
func TestNetDirRelativePathPanics(t *testing.T) {
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		installNetDir("relative/net-dir")
	}()
	if recovered == nil {
		t.Fatal("installNetDir accepted a relative directory")
	}
	if msg := fmt.Sprint(recovered); !strings.Contains(msg, "PEERS_TEST_NET_DIR must be absolute") {
		t.Fatalf("panic = %v, want it to name the absolute-path requirement", recovered)
	}
}
