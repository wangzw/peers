package link

import "net/netip"

func sourcePrefix(remote string) string {
	// Each relay and dialer tag is one source, named by the whole relayed remote
	// address; a relayed remote without a tag is a source of its own.
	if isRelayAddress(remote) {
		return remote
	}
	ap, err := netip.ParseAddrPort(remote)
	if err != nil {
		return ""
	}
	addr := ap.Addr().Unmap()
	if addr.Is4() {
		return netip.PrefixFrom(addr, 32).Masked().String()
	}
	return netip.PrefixFrom(addr.WithZone(""), 64).Masked().String()
}
