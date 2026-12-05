package relayserver

import (
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"
)

const testTrustedGateways = "10.0.0.0/8"

func clientTestAdmission(now func() time.Time, header string, prefixes ...string) *admission {
	gateways := make([]netip.Prefix, 0, len(prefixes))
	for _, p := range prefixes {
		gateways = append(gateways, netip.MustParsePrefix(p))
	}
	if len(gateways) == 0 {
		gateways = append(gateways, netip.MustParsePrefix(testTrustedGateways))
	}
	return newAdmission(admissionConfig{
		maxConnections:              64,
		maxUnauthenticated:          16,
		maxUnauthenticatedPerSource: 4,
		handshakeTimeout:            10 * time.Second,
		trustedGateways:             gateways,
		clientAddressHeader:         header,
	}, now)
}

// TestClientAddressUntrustedPeerIgnoresForwarding checks that a peer outside
// the trusted gateways is returned as the client address whichever forwarding
// header the request carries, and that the request is counted once per header
// and not counted without one.
func TestClientAddressUntrustedPeerIgnoresForwarding(t *testing.T) {
	peer := netip.MustParseAddr("192.0.2.1")
	cases := []struct {
		name       string
		configured string
		header     string
	}{
		{name: "client address header", configured: "X-Real-IP", header: "X-Real-IP"},
		{name: "Forwarded", configured: "X-Real-IP", header: "Forwarded"},
		{name: "X-Forwarded-For", configured: "X-Real-IP", header: "X-Forwarded-For"},
		{name: "configured X-Forwarded-For", configured: "X-Forwarded-For", header: "X-Forwarded-For"},
		{name: "configured Forwarded", configured: "Forwarded", header: "Forwarded"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(1000, 0)
			a := clientTestAdmission(func() time.Time { return now }, tc.configured)
			h := http.Header{}
			h.Set(tc.header, "203.0.113.9")
			got, source := a.clientAddress(peer, h)
			if got != peer {
				t.Fatalf("client address = %v, want the peer %v", got, peer)
			}
			if source != "192.0.2.1" {
				t.Fatalf("source = %q, want %q", source, "192.0.2.1")
			}
			st := a.state()
			if st.untrustedForwarding != 1 {
				t.Fatalf("untrusted forwarding = %d, want 1", st.untrustedForwarding)
			}
			if st.lastUntrustedPeer != peer {
				t.Fatalf("last untrusted peer = %v, want %v", st.lastUntrustedPeer, peer)
			}
		})
	}

	t.Run("no forwarding header", func(t *testing.T) {
		now := time.Unix(1000, 0)
		a := clientTestAdmission(func() time.Time { return now }, "X-Real-IP")
		h := http.Header{}
		h.Set("X-Other", "203.0.113.9")
		got, _ := a.clientAddress(peer, h)
		if got != peer {
			t.Fatalf("client address = %v, want the peer %v", got, peer)
		}
		if st := a.state(); st.untrustedForwarding != 0 {
			t.Fatalf("untrusted forwarding = %d, want 0", st.untrustedForwarding)
		}
	})
}

// TestClientAddressXForwardedForRightmost checks that the rightmost entry of
// X-Forwarded-For that is not a trusted gateway is the client address, across
// several field lines.
func TestClientAddressXForwardedForRightmost(t *testing.T) {
	peer := netip.MustParseAddr("10.1.2.3")
	cases := []struct {
		name   string
		values []string
		want   netip.Addr
	}{
		{name: "several field lines", values: []string{"203.0.113.9", "198.51.100.7"}, want: netip.MustParseAddr("198.51.100.7")},
		{name: "rightmost trusted skipped", values: []string{"203.0.113.9, 10.0.0.2"}, want: netip.MustParseAddr("203.0.113.9")},
		{name: "rightmost entry", values: []string{"1.1.1.1", "2.2.2.2"}, want: netip.MustParseAddr("2.2.2.2")},
		{name: "trusted entries skipped from the right", values: []string{"203.0.113.5, 10.9.9.9, 198.51.100.8, 10.0.0.2"}, want: netip.MustParseAddr("198.51.100.8")},
		{name: "trusted entry on the last field line", values: []string{"203.0.113.9", "10.0.0.2"}, want: netip.MustParseAddr("203.0.113.9")},
		{name: "port dropped", values: []string{"192.0.2.1:80"}, want: netip.MustParseAddr("192.0.2.1")},
		{name: "bracketed IPv6 with port", values: []string{"[2001:db8::1]:80"}, want: netip.MustParseAddr("2001:db8::1")},
		{name: "IPv4-mapped", values: []string{"::ffff:203.0.113.9"}, want: netip.MustParseAddr("203.0.113.9")},
		{name: "unknown rightmost falls back", values: []string{"203.0.113.9, unknown"}, want: peer},
		{name: "obfuscated rightmost falls back", values: []string{"203.0.113.9, _hidden"}, want: peer},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := clientTestAdmission(func() time.Time { return time.Unix(1000, 0) }, "X-Forwarded-For")
			h := http.Header{}
			for _, v := range tc.values {
				h.Add("X-Forwarded-For", v)
			}
			got, source := a.clientAddress(peer, h)
			if got != tc.want {
				t.Fatalf("client address = %v, want %v", got, tc.want)
			}
			if source != fuzzSource(tc.want) {
				t.Fatalf("source = %q, want %q", source, fuzzSource(tc.want))
			}
		})
	}
}

// TestClientAddressForwarded checks the for= parameter of Forwarded, with
// quoted values, brackets, ports and elements without one.
func TestClientAddressForwarded(t *testing.T) {
	peer := netip.MustParseAddr("10.1.2.3")
	cases := []struct {
		name  string
		value string
		want  netip.Addr
	}{
		{name: "plain", value: "for=192.0.2.60", want: netip.MustParseAddr("192.0.2.60")},
		{name: "quoted with port", value: `for="192.0.2.61:1234"`, want: netip.MustParseAddr("192.0.2.61")},
		{name: "quoted IPv6 with port", value: `for="[2001:db8::1]:4711"`, want: netip.MustParseAddr("2001:db8::1")},
		{name: "bracketed IPv6", value: "for=[2001:db8::2]", want: netip.MustParseAddr("2001:db8::2")},
		{name: "other parameters", value: "proto=https;for=192.0.2.62;by=10.0.0.1", want: netip.MustParseAddr("192.0.2.62")},
		{name: "element without for skipped", value: "for=192.0.2.63, proto=https, for=192.0.2.64", want: netip.MustParseAddr("192.0.2.64")},
		{name: "trailing element without for skipped", value: "for=192.0.2.63, proto=https", want: netip.MustParseAddr("192.0.2.63")},
		{name: "rightmost trusted skipped", value: "for=192.0.2.65, for=10.0.1.1", want: netip.MustParseAddr("192.0.2.65")},
		{name: "unknown rightmost falls back", value: "for=192.0.2.1, for=unknown", want: peer},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := clientTestAdmission(func() time.Time { return time.Unix(1000, 0) }, "Forwarded")
			h := http.Header{}
			h.Set("Forwarded", tc.value)
			got, _ := a.clientAddress(peer, h)
			if got != tc.want {
				t.Fatalf("client address = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestClientAddressSingleHeader checks that a configured header other than
// X-Forwarded-For or Forwarded is read as one address.
func TestClientAddressSingleHeader(t *testing.T) {
	peer := netip.MustParseAddr("10.1.2.3")
	cases := []struct {
		name   string
		values []string
		want   netip.Addr
	}{
		{name: "one address", values: []string{"192.0.2.70"}, want: netip.MustParseAddr("192.0.2.70")},
		{name: "IPv6 address", values: []string{"2001:db8::70"}, want: netip.MustParseAddr("2001:db8::70")},
		{name: "two values", values: []string{"192.0.2.71", "192.0.2.72"}, want: peer},
		{name: "invalid value", values: []string{"not an address"}, want: peer},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := clientTestAdmission(func() time.Time { return time.Unix(1000, 0) }, "X-Real-IP")
			h := http.Header{}
			for _, v := range tc.values {
				h.Add("X-Real-IP", v)
			}
			got, _ := a.clientAddress(peer, h)
			if got != tc.want {
				t.Fatalf("client address = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestClientAddressFallbacks checks every case in which the client address is
// the peer.
func TestClientAddressFallbacks(t *testing.T) {
	peer := netip.MustParseAddr("10.1.2.3")
	cases := []struct {
		name       string
		configured string
		header     string
		value      string
	}{
		{name: "missing header", configured: "X-Forwarded-For", header: "X-Forwarded-For"},
		{name: "no entry left", configured: "X-Forwarded-For", header: "X-Forwarded-For", value: "10.0.0.1, 10.0.0.2"},
		{name: "unknown entry", configured: "X-Forwarded-For", header: "X-Forwarded-For", value: "unknown"},
		{name: "obfuscated entry", configured: "X-Forwarded-For", header: "X-Forwarded-For", value: "_hidden"},
		{name: "zoned entry", configured: "X-Forwarded-For", header: "X-Forwarded-For", value: "fe80::1%eth0"},
		{name: "Forwarded without for", configured: "Forwarded", header: "Forwarded", value: "proto=https"},
		{name: "Forwarded unknown", configured: "Forwarded", header: "Forwarded", value: "for=unknown"},
		{name: "Forwarded obfuscated", configured: "Forwarded", header: "Forwarded", value: "for=_hidden"},
		{name: "empty Forwarded", configured: "Forwarded", header: "Forwarded", value: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := clientTestAdmission(func() time.Time { return time.Unix(1000, 0) }, tc.configured)
			h := http.Header{}
			if tc.value != "" {
				h.Set(tc.header, tc.value)
			}
			got, _ := a.clientAddress(peer, h)
			if got != peer {
				t.Fatalf("client address = %v, want the peer %v", got, peer)
			}
		})
	}
}

// TestClientAddressSources checks the source text of IPv4, IPv6, IPv4-mapped
// and non-IP peer addresses.
func TestClientAddressSources(t *testing.T) {
	cases := []struct {
		name       string
		peer       netip.Addr
		wantClient netip.Addr
		wantSource string
	}{
		{name: "IPv4", peer: netip.MustParseAddr("192.0.2.1"), wantClient: netip.MustParseAddr("192.0.2.1"), wantSource: "192.0.2.1"},
		{name: "IPv6", peer: netip.MustParseAddr("2001:db8:1:2:3:4:5:6"), wantClient: netip.MustParseAddr("2001:db8:1:2:3:4:5:6"), wantSource: "2001:db8:1:2::/64"},
		{name: "IPv4-mapped", peer: netip.MustParseAddr("::ffff:192.0.2.1"), wantClient: netip.MustParseAddr("192.0.2.1"), wantSource: "192.0.2.1"},
		{name: "no address", peer: netip.Addr{}, wantClient: netip.Addr{}, wantSource: "unknown"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := clientTestAdmission(func() time.Time { return time.Unix(1000, 0) }, "X-Forwarded-For")
			got, source := a.clientAddress(tc.peer, http.Header{})
			if got != tc.wantClient {
				t.Fatalf("client address = %v, want %v", got, tc.wantClient)
			}
			if source != tc.wantSource {
				t.Fatalf("source = %q, want %q", source, tc.wantSource)
			}
		})
	}
}

// TestUntrustedForwardingWindow checks that untrusted forwarding requests are
// counted by minute for ten minutes and that state names the most recent peer.
func TestUntrustedForwardingWindow(t *testing.T) {
	start := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	now := start.Add(10 * time.Second)
	a := clientTestAdmission(func() time.Time { return now }, "X-Forwarded-For")
	first := netip.MustParseAddr("192.0.2.1")
	second := netip.MustParseAddr("192.0.2.2")

	h := http.Header{}
	h.Set("X-Forwarded-For", "203.0.113.9")
	a.clientAddress(first, h)
	now = start.Add(5*time.Minute + 20*time.Second)
	a.clientAddress(second, h)

	st := a.state()
	if st.untrustedForwarding != 2 {
		t.Fatalf("untrusted forwarding = %d, want 2", st.untrustedForwarding)
	}
	if st.lastUntrustedPeer != second {
		t.Fatalf("last untrusted peer = %v, want %v", st.lastUntrustedPeer, second)
	}

	now = start.Add(11 * time.Minute)
	st = a.state()
	if st.untrustedForwarding != 1 {
		t.Fatalf("untrusted forwarding after the minute expired = %d, want 1", st.untrustedForwarding)
	}
	if st.lastUntrustedPeer != second {
		t.Fatalf("last untrusted peer = %v, want %v", st.lastUntrustedPeer, second)
	}

	now = start.Add(16 * time.Minute)
	st = a.state()
	if st.untrustedForwarding != 0 {
		t.Fatalf("untrusted forwarding after both minutes expired = %d, want 0", st.untrustedForwarding)
	}
	if st.lastUntrustedPeer.IsValid() {
		t.Fatalf("last untrusted peer = %v, want the zero address", st.lastUntrustedPeer)
	}
}

// TestUntrustedForwardingDoesNotGrowWithRequests checks that the window keeps
// one minute count no matter how many requests arrive in that minute.
func TestUntrustedForwardingDoesNotGrowWithRequests(t *testing.T) {
	now := time.Date(2026, 1, 1, 10, 0, 30, 0, time.UTC)
	a := clientTestAdmission(func() time.Time { return now }, "X-Forwarded-For")
	h := http.Header{}
	h.Set("X-Forwarded-For", "203.0.113.9")
	peer := netip.MustParseAddr("192.0.2.1")

	for i := 0; i < 100000; i++ {
		a.clientAddress(peer, h)
	}
	if st := a.state(); st.untrustedForwarding != 100000 {
		t.Fatalf("untrusted forwarding = %d, want 100000", st.untrustedForwarding)
	}
	buckets := len(a.untrustedMinutes)
	if buckets > maxUntrustedMinutes {
		t.Fatalf("the window holds %d minute counts, want at most %d", buckets, maxUntrustedMinutes)
	}
}

// TestUntrustedForwardingWindowBeyondElevenMinutes checks that the minute
// counts stay bounded over more than eleven minutes without state or sweep.
func TestUntrustedForwardingWindowBeyondElevenMinutes(t *testing.T) {
	now := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	a := clientTestAdmission(func() time.Time { return now }, "X-Forwarded-For")
	h := http.Header{}
	h.Set("X-Forwarded-For", "203.0.113.9")
	peer := netip.MustParseAddr("192.0.2.1")

	for i := 0; i < 20; i++ {
		a.clientAddress(peer, h)
		now = now.Add(time.Minute)
	}
	if buckets := len(a.untrustedMinutes); buckets > maxUntrustedMinutes {
		t.Fatalf("the window holds %d minute counts, want at most %d", buckets, maxUntrustedMinutes)
	}
}

// TestUntrustedForwardingLastPeerWithinWindow checks that the latest peer stays
// while its minute is still counted.
func TestUntrustedForwardingLastPeerWithinWindow(t *testing.T) {
	start := time.Date(2026, 1, 1, 10, 0, 30, 0, time.UTC)
	now := start
	a := clientTestAdmission(func() time.Time { return now }, "X-Forwarded-For")
	h := http.Header{}
	h.Set("X-Forwarded-For", "203.0.113.9")
	peer := netip.MustParseAddr("192.0.2.1")

	a.clientAddress(peer, h)
	now = start.Add(10*time.Minute + 15*time.Second)
	st := a.state()
	if st.untrustedForwarding > 0 && !st.lastUntrustedPeer.IsValid() {
		t.Fatalf("count %d remains but the latest peer was cleared", st.untrustedForwarding)
	}
	if st.untrustedForwarding == 0 && st.lastUntrustedPeer.IsValid() {
		t.Fatalf("count and latest peer must be zero together: %+v", st)
	}
}

// TestNewAdmissionCopiesGateways checks that newAdmission keeps its own copy of
// the trusted gateway prefixes.
func TestNewAdmissionCopiesGateways(t *testing.T) {
	prefixes := []netip.Prefix{netip.MustParsePrefix(testTrustedGateways)}
	a := newAdmission(admissionConfig{
		maxConnections:              64,
		maxUnauthenticated:          16,
		maxUnauthenticatedPerSource: 4,
		handshakeTimeout:            10 * time.Second,
		trustedGateways:             prefixes,
		clientAddressHeader:         "X-Forwarded-For",
	}, func() time.Time { return time.Unix(1000, 0) })
	prefixes[0] = netip.MustParsePrefix("192.0.2.0/24")
	if !a.trusted(netip.MustParseAddr("10.1.2.3")) {
		t.Fatal("newAdmission kept the caller's gateway slice")
	}
}

// TestClientAddressCaseInsensitiveHeaderName checks that the configured header
// name matches X-Forwarded-For and Forwarded in any letter case.
func TestClientAddressCaseInsensitiveHeaderName(t *testing.T) {
	peer := netip.MustParseAddr("10.1.2.3")
	cases := []struct {
		name       string
		configured string
		header     string
		value      string
		want       netip.Addr
	}{
		{name: "lowercase X-Forwarded-For", configured: "x-forwarded-for", header: "X-Forwarded-For", value: "203.0.113.9, 10.0.0.2", want: netip.MustParseAddr("203.0.113.9")},
		{name: "uppercase Forwarded", configured: "FORWARDED", header: "Forwarded", value: "for=192.0.2.60", want: netip.MustParseAddr("192.0.2.60")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := clientTestAdmission(func() time.Time { return time.Unix(1000, 0) }, tc.configured)
			h := http.Header{}
			h.Set(tc.header, tc.value)
			got, _ := a.clientAddress(peer, h)
			if got != tc.want {
				t.Fatalf("client address = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestClientAddressMappedAndTrust checks that an IPv4-mapped address is taken
// as IPv4 in the client address and in the trusted-gateway test.
func TestClientAddressMappedAndTrust(t *testing.T) {
	a := clientTestAdmission(func() time.Time { return time.Unix(1000, 0) }, "X-Forwarded-For")
	h := http.Header{}
	h.Set("X-Forwarded-For", "::ffff:203.0.113.9")
	got, source := a.clientAddress(netip.MustParseAddr("10.1.2.3"), h)
	if got != netip.MustParseAddr("203.0.113.9") {
		t.Fatalf("client address = %v, want 203.0.113.9", got)
	}
	if source != "203.0.113.9" {
		t.Fatalf("source = %q, want 203.0.113.9", source)
	}
	if !a.trusted(netip.MustParseAddr("::ffff:10.1.2.3")) {
		t.Fatal("a mapped address in the trusted prefix is not trusted")
	}
	if a.trusted(netip.MustParseAddr("::ffff:192.0.2.1")) {
		t.Fatal("a mapped address outside the trusted prefix is trusted")
	}
}

// TestTrustedPeerForwardingNotCounted checks that a trusted peer's forwarding
// header is not counted as untrusted forwarding.
func TestTrustedPeerForwardingNotCounted(t *testing.T) {
	a := clientTestAdmission(func() time.Time { return time.Unix(1000, 0) }, "X-Forwarded-For")
	h := http.Header{}
	h.Set("X-Forwarded-For", "203.0.113.9")
	a.clientAddress(netip.MustParseAddr("10.1.2.3"), h)
	if st := a.state(); st.untrustedForwarding != 0 {
		t.Fatalf("untrusted forwarding = %d, want 0 for a trusted peer", st.untrustedForwarding)
	}
}

// TestTrusted checks the trusted-gateway membership test.
func TestTrusted(t *testing.T) {
	a := clientTestAdmission(func() time.Time { return time.Unix(1000, 0) }, "X-Forwarded-For")
	if !a.trusted(netip.MustParseAddr("10.1.2.3")) {
		t.Fatal("an address in the trusted prefix is not trusted")
	}
	if a.trusted(netip.MustParseAddr("192.0.2.1")) {
		t.Fatal("an address outside the trusted prefix is trusted")
	}
	if a.trusted(netip.Addr{}) {
		t.Fatal("the zero address is trusted")
	}
}

func fuzzNormalize(peerStr string) netip.Addr {
	a, err := netip.ParseAddr(peerStr)
	if err != nil {
		return netip.Addr{}
	}
	return a.Unmap().WithZone("")
}

func fuzzInTrusted(a netip.Addr, prefixes []netip.Prefix) bool {
	for _, p := range prefixes {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

func fuzzSource(a netip.Addr) string {
	if !a.IsValid() {
		return "unknown"
	}
	if a.Is4() {
		return a.String()
	}
	return netip.PrefixFrom(a, 64).Masked().String()
}

// fuzzListContains reports whether got is an address the list header value may
// legitimately resolve to: one entry of X-Forwarded-For, or the for= parameter
// of one element of Forwarded. Values of other parameters, such as by= or
// host=, do not count.
func fuzzListContains(name, value string, got netip.Addr) bool {
	if strings.EqualFold(name, "Forwarded") {
		for _, element := range fuzzSplitOutsideQuotes(value, ',') {
			for _, param := range fuzzSplitOutsideQuotes(element, ';') {
				pname, pvalue, ok := strings.Cut(param, "=")
				if !ok || !strings.EqualFold(strings.TrimSpace(pname), "for") {
					continue
				}
				if a, ok := fuzzParseListValue(pvalue, true); ok && a == got {
					return true
				}
			}
		}
		return false
	}
	for _, entry := range strings.Split(value, ",") {
		if a, ok := fuzzParseListValue(entry, false); ok && a == got {
			return true
		}
	}
	return false
}

// fuzzSplitOutsideQuotes splits s at sep outside double quotes and backslash
// escapes.
func fuzzSplitOutsideQuotes(s string, sep rune) []string {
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

// fuzzParseListValue parses one list entry with the forms the design allows: an
// optionally quoted value, a bracketed IPv6 address, and an appended port.
func fuzzParseListValue(s string, quoted bool) (netip.Addr, bool) {
	s = strings.TrimSpace(s)
	if quoted {
		s = fuzzUnquote(s)
		s = strings.TrimSpace(s)
	}
	if s == "" || s[0] == '_' {
		return netip.Addr{}, false
	}
	if s[0] == '[' {
		end := strings.IndexByte(s, ']')
		if end < 0 {
			return netip.Addr{}, false
		}
		rest := s[end+1:]
		if rest != "" && (rest[0] != ':' || !fuzzValidPort(rest[1:])) {
			return netip.Addr{}, false
		}
		return fuzzParseAddrOnly(s[1:end])
	}
	if a, ok := fuzzParseAddrOnly(s); ok {
		return a, true
	}
	if i := strings.LastIndexByte(s, ':'); i > 0 {
		host, port := s[:i], s[i+1:]
		if !strings.Contains(host, ":") && fuzzValidPort(port) {
			return fuzzParseAddrOnly(host)
		}
	}
	return netip.Addr{}, false
}

func fuzzUnquote(s string) string {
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

func fuzzParseAddrOnly(s string) (netip.Addr, bool) {
	a, err := netip.ParseAddr(strings.TrimSpace(s))
	if err != nil || a.Zone() != "" {
		return netip.Addr{}, false
	}
	return a.Unmap(), true
}

func fuzzValidPort(s string) bool {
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

// FuzzClientAddress checks that a peer outside the trusted gateways resolves to
// itself, that a list header resolves to the peer or an entry outside the
// trusted gateways, and that a single-address header resolves to the peer or
// its value, without panicking.
func FuzzClientAddress(f *testing.F) {
	f.Add("192.0.2.1", "xff", "203.0.113.9, 10.0.0.2")
	f.Add("10.1.2.3", "forwarded", `for="[2001:db8::1]:4711", for=10.0.0.2`)
	f.Add("10.1.2.3", "single", "unknown")
	f.Add("2001:db8::1", "xff", "fe80::1%eth0")
	f.Add("", "forwarded", "")
	f.Add("10.1.2.3", "single", "10.0.0.5")
	f.Add("10.0.0.0", "forwarded", `for="[1\::]"`)
	f.Add("10.0.0.0", "forwarded", `for="[::\]"`)
	f.Add("10.0.0.0", "xff", "0.0.0.0:70000")
	f.Add("10.0.0.0", "xff", "0.0.0.0\v:0")
	prefixes := []netip.Prefix{netip.MustParsePrefix(testTrustedGateways), netip.MustParsePrefix("2001:db8::/32")}
	now := func() time.Time { return time.Unix(1000, 0) }
	f.Fuzz(func(t *testing.T, peerStr, kind, value string) {
		peer := fuzzNormalize(peerStr)
		name, header := "X-Real-IP", "X-Real-IP"
		switch kind {
		case "xff":
			name, header = "X-Forwarded-For", "X-Forwarded-For"
		case "forwarded":
			name, header = "Forwarded", "Forwarded"
		}
		cfg := admissionConfig{
			maxConnections:              64,
			maxUnauthenticated:          16,
			maxUnauthenticatedPerSource: 4,
			handshakeTimeout:            10 * time.Second,
			trustedGateways:             prefixes,
			clientAddressHeader:         name,
		}
		h := http.Header{}
		h.Set(header, value)
		a := newAdmission(cfg, now)
		got, source := a.clientAddress(peer, h)
		if !fuzzInTrusted(peer, prefixes) {
			if got != peer {
				t.Fatalf("peer %v outside the trusted gateways resolved to %v", peer, got)
			}
		} else if name == "X-Forwarded-For" || name == "Forwarded" {
			if got != peer {
				if !got.IsValid() {
					t.Fatalf("client address %v is neither the peer %v nor valid", got, peer)
				}
				if got.Zone() != "" {
					t.Fatalf("client address %v carries a zone", got)
				}
				if fuzzInTrusted(got, prefixes) {
					t.Fatalf("client address %v is a trusted gateway", got)
				}
				if !fuzzListContains(name, value, got) {
					t.Fatalf("client address %v is not an entry of %q", got, value)
				}
			}
		} else {
			want := peer
			if v, err := netip.ParseAddr(strings.TrimSpace(value)); err == nil && v.Zone() == "" {
				want = v.Unmap()
			}
			if got != want {
				t.Fatalf("single-address header %q resolved to %v, want %v", value, got, want)
			}
		}
		if want := fuzzSource(got); source != want {
			t.Fatalf("source = %q, want %q for client address %v", source, want, got)
		}
	})
}
