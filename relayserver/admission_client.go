package relayserver

import (
	"net/http"
	"net/netip"
)

// clientAddress returns the client address of a request from peer and the text
// of its source.
func (a *admission) clientAddress(peer netip.Addr, h http.Header) (netip.Addr, string) {
	return netip.Addr{}, ""
}

// trusted reports whether peer lies in the configured trusted gateways.
func (a *admission) trusted(peer netip.Addr) bool {
	return false
}
