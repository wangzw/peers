//go:build peers_testenv && linux

package config

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
)

const netDirEnv = "PEERS_TEST_NET_DIR"

// installNetDir makes every default-route enumeration read the network view the
// files in dir describe instead of the kernel's, until the package variables
// are restored. Each enumeration re-reads the files.
func installNetDir(dir string) {
	if !filepath.IsAbs(dir) {
		panic("PEERS_TEST_NET_DIR must be absolute")
	}
	baseRead := routeReadFile
	baseAddrs := routeInterfaceAddrs
	routeReadFile = func(name string) ([]byte, error) {
		switch name {
		case "/proc/net/route":
			return os.ReadFile(filepath.Join(dir, "route"))
		case "/proc/net/ipv6_route":
			return os.ReadFile(filepath.Join(dir, "ipv6_route"))
		case "/proc/net/if_inet6":
			data, err := os.ReadFile(filepath.Join(dir, "if_inet6"))
			if errors.Is(err, os.ErrNotExist) {
				return baseRead(name)
			}
			return data, err
		default:
			return baseRead(name)
		}
	}
	routeInterfaceAddrs = func(name string) ([]net.Addr, error) {
		overrides, err := readIfaddrs(filepath.Join(dir, "ifaddrs"))
		if err != nil {
			return nil, err
		}
		if addrs, ok := overrides[name]; ok {
			return addrs, nil
		}
		return baseAddrs(name)
	}
}

// readIfaddrs parses a file of "<ifname> <ipv4-cidr>" lines. A missing file
// lists no interface; an unreadable or malformed file is an error.
func readIfaddrs(path string) (map[string][]net.Addr, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("cannot read %s: %w", path, err)
	}
	out := make(map[string][]net.Addr)
	for i, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return nil, fmt.Errorf("%s line %d: expected \"<ifname> <cidr>\", got %d fields", path, i+1, len(fields))
		}
		ip, ipnet, err := net.ParseCIDR(fields[1])
		if err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, i+1, err)
		}
		ip4 := ip.To4()
		if ip4 == nil {
			return nil, fmt.Errorf("%s line %d: %q is not an IPv4 address", path, i+1, fields[1])
		}
		out[fields[0]] = append(out[fields[0]], &net.IPNet{IP: ip4, Mask: ipnet.Mask})
	}
	return out, nil
}

func init() {
	if dir := os.Getenv(netDirEnv); dir != "" {
		installNetDir(dir)
	}
}
