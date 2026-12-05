package relayserver

import (
	"net/http"
	"net/netip"
	"strings"
	"time"
)

// clientAddress returns the client address of a request from peer and the text
// of its source. For a peer outside the trusted gateways it returns the peer
// and counts a request that carries a forwarding header. The header is parsed
// outside admission's lock.
func (a *admission) clientAddress(peer netip.Addr, h http.Header) (netip.Addr, string) {
	peer = normalizeAddr(peer)
	a.mu.Lock()
	cfg := a.cfg
	a.mu.Unlock()
	if !trustedIn(cfg.trustedGateways, peer) {
		if carriesForwarding(cfg.clientAddressHeader, h) {
			a.mu.Lock()
			a.recordUntrustedLocked(peer)
			a.mu.Unlock()
		}
		return peer, sourceOf(peer)
	}
	client := clientFromHeader(peer, cfg.clientAddressHeader, h, cfg.trustedGateways)
	return client, sourceOf(client)
}

// trusted reports whether peer lies in the configured trusted gateways.
func (a *admission) trusted(peer netip.Addr) bool {
	a.mu.Lock()
	gateways := a.cfg.trustedGateways
	a.mu.Unlock()
	return trustedIn(gateways, peer)
}

// trustedLocked reports whether peer lies in the current trusted gateways.
// The caller holds a.mu.
func (a *admission) trustedLocked(peer netip.Addr) bool {
	return trustedIn(a.cfg.trustedGateways, peer)
}

// trustedIn reports whether peer lies in gateways.
func trustedIn(gateways []netip.Prefix, peer netip.Addr) bool {
	peer = normalizeAddr(peer)
	if !peer.IsValid() {
		return false
	}
	for _, prefix := range gateways {
		if prefix.Contains(peer) {
			return true
		}
	}
	return false
}

// carriesForwarding reports whether the request carries the configured client
// address header, Forwarded or X-Forwarded-For.
func carriesForwarding(name string, h http.Header) bool {
	if name != "" && len(h.Values(name)) > 0 {
		return true
	}
	return len(h.Values("Forwarded")) > 0 || len(h.Values("X-Forwarded-For")) > 0
}

// recordUntrustedLocked counts one untrusted forwarding request in its minute
// and remembers the latest peer. The caller holds a.mu.
func (a *admission) recordUntrustedLocked(peer netip.Addr) {
	now := a.now()
	minute := now.Truncate(time.Minute)
	a.pruneUntrustedLocked(now)
	if n := len(a.untrustedMinutes); n == 0 || !a.untrustedMinutes[n-1].minute.Equal(minute) {
		a.untrustedMinutes = append(a.untrustedMinutes, untrustedMinute{minute: minute})
		if len(a.untrustedMinutes) > maxUntrustedMinutes {
			a.untrustedMinutes = a.untrustedMinutes[len(a.untrustedMinutes)-maxUntrustedMinutes:]
		}
	}
	a.untrustedMinutes[len(a.untrustedMinutes)-1].count++
	a.lastUntrustedPeer = peer
	a.lastUntrustedAt = now
	a.sourceCountLocked(sourceOf(peer)).untrustedForwarding++
}

// pruneUntrustedLocked drops the minute counts and the latest peer older than
// the window. The caller holds a.mu.
func (a *admission) pruneUntrustedLocked(now time.Time) {
	cutoff := now.Add(-untrustedForwardingWindow).Truncate(time.Minute)
	keep := a.untrustedMinutes[:0]
	for _, minute := range a.untrustedMinutes {
		if !minute.minute.Before(cutoff) {
			keep = append(keep, minute)
		}
	}
	a.untrustedMinutes = keep
	if !a.lastUntrustedAt.IsZero() && a.lastUntrustedAt.Truncate(time.Minute).Before(cutoff) {
		a.lastUntrustedPeer = netip.Addr{}
		a.lastUntrustedAt = time.Time{}
	}
}

// sourceCountLocked returns the count entry of source, creating it. A record
// of a source beyond maxSummaryTable counts into otherCount, adding one to
// otherCount.sources: a source outside the table is never remembered. The
// caller holds a.mu.
func (a *admission) sourceCountLocked(source string) *sourceCount {
	if sc, ok := a.sources[source]; ok {
		return sc
	}
	if len(a.sources) >= maxSummaryTable {
		a.otherCount.sources++
		return &a.otherCount
	}
	sc := &sourceCount{sources: 1}
	a.sources[source] = sc
	return sc
}

// clientFromHeader returns the client address the configured header names, or
// peer when the header is missing or does not resolve.
func clientFromHeader(peer netip.Addr, name string, h http.Header, gateways []netip.Prefix) netip.Addr {
	switch {
	case strings.EqualFold(name, "Forwarded"):
		return rightmostOutsideTrusted(peer, forwardedEntries(h.Values("Forwarded")), gateways)
	case strings.EqualFold(name, "X-Forwarded-For"):
		return rightmostOutsideTrusted(peer, xForwardedForEntries(h.Values("X-Forwarded-For")), gateways)
	default:
		values := h.Values(name)
		if len(values) != 1 {
			return peer
		}
		if e := parseAddrOnly(values[0]); e.ok {
			return e.addr
		}
		return peer
	}
}

// rightmostOutsideTrusted returns the rightmost entry that is not a trusted
// gateway, or peer when no entry resolves to one.
func rightmostOutsideTrusted(peer netip.Addr, entries []forwardedEntry, gateways []netip.Prefix) netip.Addr {
	for i := len(entries) - 1; i >= 0; i-- {
		e := entries[i]
		if !e.ok {
			return peer
		}
		if trustedIn(gateways, e.addr) {
			continue
		}
		return e.addr
	}
	return peer
}

// forwardedEntry is one header entry, ok when it parsed as an address.
type forwardedEntry struct {
	addr netip.Addr
	ok   bool
}

// xForwardedForEntries parses the comma-separated entries of every
// X-Forwarded-For field line in order.
func xForwardedForEntries(lines []string) []forwardedEntry {
	var entries []forwardedEntry
	for _, line := range lines {
		for _, part := range strings.Split(line, ",") {
			entries = append(entries, parseForwardedValue(part))
		}
	}
	return entries
}

// forwardedEntries parses the for= parameter of every element of the Forwarded
// field lines, skipping elements without one.
func forwardedEntries(lines []string) []forwardedEntry {
	var entries []forwardedEntry
	for _, line := range lines {
		for _, element := range splitOutsideQuotes(line, ',') {
			value, ok := forwardedFor(element)
			if !ok {
				continue
			}
			entries = append(entries, parseForwardedValue(value))
		}
	}
	return entries
}

// forwardedFor returns the unquoted for= parameter of one Forwarded element.
func forwardedFor(element string) (string, bool) {
	for _, param := range splitOutsideQuotes(element, ';') {
		name, value, found := strings.Cut(param, "=")
		if !found || !strings.EqualFold(strings.TrimSpace(name), "for") {
			continue
		}
		return unquote(strings.TrimSpace(value)), true
	}
	return "", false
}

// splitOutsideQuotes splits s at sep outside double quotes and backslash
// escapes.
func splitOutsideQuotes(s string, sep rune) []string {
	var parts []string
	start := 0
	quoted := false
	escaped := false
	for i, r := range s {
		switch {
		case escaped:
			escaped = false
		case quoted && r == '\\':
			escaped = true
		case r == '"':
			quoted = !quoted
		case r == sep && !quoted:
			parts = append(parts, s[start:i])
			start = i + len(string(r))
		}
	}
	return append(parts, s[start:])
}

// unquote strips the double quotes around an RFC 7239 quoted-string and
// resolves its backslash escapes.
func unquote(s string) string {
	if len(s) < 2 || s[0] != '"' || s[len(s)-1] != '"' {
		return s
	}
	var b strings.Builder
	for i := 1; i < len(s)-1; i++ {
		if s[i] == '\\' && i+1 < len(s)-1 {
			i++
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// parseForwardedValue parses an address that may be bracketed and may carry a
// port. An obfuscated identifier, an unparsable value or a zone is not ok.
func parseForwardedValue(s string) forwardedEntry {
	s = strings.TrimSpace(s)
	if s == "" || s[0] == '_' {
		return forwardedEntry{}
	}
	if strings.HasPrefix(s, "[") {
		end := strings.IndexByte(s, ']')
		if end < 0 {
			return forwardedEntry{}
		}
		rest := s[end+1:]
		if rest != "" && (rest[0] != ':' || !validPort(rest[1:])) {
			return forwardedEntry{}
		}
		return parseAddrOnly(s[1:end])
	}
	if e := parseAddrOnly(s); e.ok {
		return e
	}
	if i := strings.LastIndexByte(s, ':'); i > 0 {
		host, port := s[:i], s[i+1:]
		if !strings.Contains(host, ":") && validPort(port) {
			return parseAddrOnly(host)
		}
	}
	return forwardedEntry{}
}

// parseAddrOnly parses one IP address without brackets, a port or a zone.
func parseAddrOnly(s string) forwardedEntry {
	a, err := netip.ParseAddr(strings.TrimSpace(s))
	if err != nil || a.Zone() != "" {
		return forwardedEntry{}
	}
	return forwardedEntry{addr: a.Unmap(), ok: true}
}

// validPort reports whether s is a decimal port.
func validPort(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// normalizeAddr takes an IPv4-mapped IPv6 address as IPv4 and drops a zone.
func normalizeAddr(a netip.Addr) netip.Addr {
	if !a.IsValid() {
		return netip.Addr{}
	}
	a = a.Unmap()
	if a.Zone() != "" {
		a = a.WithZone("")
	}
	return a
}

// sourceOf returns the source text of a: an IPv4 address, an IPv6 /64 prefix,
// or "unknown" for an address that is not an IP address.
func sourceOf(a netip.Addr) string {
	a = normalizeAddr(a)
	if !a.IsValid() {
		return sourceUnknown
	}
	if a.Is4() {
		return a.String()
	}
	return netip.PrefixFrom(a, 64).Masked().String()
}
