package pairing

import (
	"net"
	"net/netip"
	"strings"
)

// sharedAddressSpace is the IPv4 shared address space (RFC 6598) that carrier
// networks and overlays reuse.
var sharedAddressSpace = netip.MustParsePrefix("100.64.0.0/10")

// checkedPairingAddress reports whether the card check applies to the direct
// address dialAddr. It applies when the host is a domain name or an IP address
// that names the same endpoint from every network. An IPv4-mapped IPv6 address
// is judged by the IPv4 address it unmaps to.
func checkedPairingAddress(dialAddr string) bool {
	host, _, err := net.SplitHostPort(dialAddr)
	if err != nil {
		return false
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		// A host that is not an IP address is a domain name.
		return true
	}
	return globallyRoutable(ip)
}

// globallyRoutable reports whether ip names one host from every network.
// Unspecified, loopback, link-local, multicast, private (RFC 1918),
// unique-local (RFC 4193) and shared-address-space addresses do not.
func globallyRoutable(ip netip.Addr) bool {
	ip = ip.Unmap()
	return !ip.IsUnspecified() && !ip.IsLoopback() && !ip.IsLinkLocalUnicast() &&
		!ip.IsMulticast() && !ip.IsPrivate() && !sharedAddressSpace.Contains(ip)
}

// nonCanonicalNumericHost reports whether host is written only with inet_aton
// numeric forms that netip.ParseAddr rejects: each dot-separated part is all
// decimal digits or 0x/0X-prefixed hexadecimal digits, which may be absent.
func nonCanonicalNumericHost(host string) bool {
	if _, err := netip.ParseAddr(host); err == nil {
		return false
	}
	for _, part := range strings.Split(host, ".") {
		if !numericHostPart(part) {
			return false
		}
	}
	return true
}

func numericHostPart(part string) bool {
	if len(part) >= 2 && part[0] == '0' && (part[1] == 'x' || part[1] == 'X') {
		for i := 2; i < len(part); i++ {
			c := part[i]
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
				return false
			}
		}
		return true
	}
	if part == "" {
		return false
	}
	for i := 0; i < len(part); i++ {
		if part[i] < '0' || part[i] > '9' {
			return false
		}
	}
	return true
}
