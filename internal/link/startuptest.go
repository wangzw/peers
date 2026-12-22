package link

import (
	"net"
	"net/netip"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// passesStartupTest reports whether addr may be dialed in a round that applies
// the startup test. local is this host's non-loopback interface networks of that
// round; usable answers Relays.Usable for a relay's canonical host:port.
func passesStartupTest(addr string, relationship []string, last string, local []*net.IPNet, usable func(relay string) bool) bool {
	if isRelayAddress(addr) {
		relay, _, err := relayaddr.Parse(addr)
		if err != nil {
			return false
		}
		return usable != nil && usable(relay)
	}
	if directAddressRecorded(addr, relationship) || directAddressIsLast(addr, last) {
		return true
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		// A host that is not an IP address is a domain name, resolved or not by
		// the dial itself; every domain name passes as it did at pairing.
		return true
	}
	ip = ip.Unmap()
	if pairing.GloballyRoutable(ip) || ip.IsLoopback() {
		return true
	}
	wire := net.IP(ip.AsSlice())
	for _, network := range local {
		if network != nil && network.Contains(wire) {
			return true
		}
	}
	return false
}

// directAddressRecorded reports whether addr, as a direct address, equals one of
// the recorded relationship addresses after canonicalization.
func directAddressRecorded(addr string, relationship []string) bool {
	want := pairing.CanonicalAddress(addr)
	for _, recorded := range relationship {
		if isRelayAddress(recorded) {
			continue
		}
		if pairing.CanonicalAddress(recorded) == want {
			return true
		}
	}
	return false
}

// directAddressIsLast reports whether addr equals last as a direct address after
// canonicalization.
func directAddressIsLast(addr, last string) bool {
	if last == "" || isRelayAddress(last) {
		return false
	}
	return pairing.CanonicalAddress(last) == pairing.CanonicalAddress(addr)
}
