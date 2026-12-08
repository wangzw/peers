package config

import (
	"bytes"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

func wildcardListen(port int) listenAddr {
	return listenAddr{set: true, all: true, host: "", port: port}
}

func specificListen(host string, port int) listenAddr {
	return listenAddr{set: true, all: false, host: host, port: port}
}

func directAddr(addr string) AdvertisedAddr {
	return AdvertisedAddr{Kind: AdvertisedKindDirect, Addr: addr}
}

func directHostPort(host string, port int) AdvertisedAddr {
	return directAddr(net.JoinHostPort(host, strconv.Itoa(port)))
}

func mustAddr(t *testing.T, s string) netip.Addr {
	t.Helper()
	a, err := netip.ParseAddr(s)
	if err != nil {
		t.Fatalf("parse %q: %v", s, err)
	}
	return a
}

func assertAddresses(t *testing.T, got, want []AdvertisedAddr) {
	t.Helper()
	if !sameAddresses(got, want) {
		t.Fatalf("advertised addresses = %v, want %v", got, want)
	}
	for _, a := range got {
		if a.Kind != AdvertisedKindDirect {
			t.Fatalf("address %v has kind %q, want %q", a, a.Kind, AdvertisedKindDirect)
		}
	}
}

func makeExtra(n int) []AdvertisedAddr {
	out := make([]AdvertisedAddr, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, directAddr("extra"+strconv.Itoa(i+1)+".example:17443"))
	}
	return out
}

func makeRoutes(n int) []netip.Addr {
	out := make([]netip.Addr, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, netip.AddrFrom4([4]byte{192, 0, 2, byte(i + 1)}))
	}
	return out
}

// TestAdvertisedCombinationTable checks every row of the listen/advertise
// combination table without touching the host network.
func TestAdvertisedCombinationTable(t *testing.T) {
	routes := []netip.Addr{mustAddr(t, "192.0.2.20"), mustAddr(t, "2001:db8::20")}
	tests := []struct {
		name   string
		listen listenAddr
		adv    advertiseSpec
		extra  []AdvertisedAddr
		want   []AdvertisedAddr
	}{
		{
			name:   "row 1 host:port ignores default routes",
			listen: wildcardListen(17443),
			adv:    advertiseSpec{Kind: advertiseKindHostPort, Host: "b.example", Port: 443},
			want:   []AdvertisedAddr{directHostPort("b.example", 443)},
		},
		{
			name:   "row 2 host takes the listen port",
			listen: wildcardListen(17443),
			adv:    advertiseSpec{Kind: advertiseKindHost, Host: "b.example"},
			want:   []AdvertisedAddr{directHostPort("b.example", 17443)},
		},
		{
			name:   "row 3 specific listen is the first item",
			listen: specificListen("192.0.2.20", 17443),
			adv:    advertiseSpec{Kind: advertiseKindNone},
			want:   []AdvertisedAddr{directHostPort("192.0.2.20", 17443)},
		},
		{
			name:   "row 4 default routes with the listen port",
			listen: wildcardListen(17443),
			adv:    advertiseSpec{Kind: advertiseKindNone},
			want: []AdvertisedAddr{
				directHostPort("192.0.2.20", 17443),
				directHostPort("2001:db8::20", 17443),
			},
		},
		{
			name:   "row 5 default routes with the advertise port",
			listen: wildcardListen(17443),
			adv:    advertiseSpec{Kind: advertiseKindPort, Port: 18443},
			want: []AdvertisedAddr{
				directHostPort("192.0.2.20", 18443),
				directHostPort("2001:db8::20", 18443),
			},
		},
		{
			name:   "row 6 no listen and no advertise",
			listen: listenAddr{},
			adv:    advertiseSpec{Kind: advertiseKindNone},
			want:   []AdvertisedAddr{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := computeAdvertised(tt.listen, tt.adv, tt.extra, routes)
			if err != nil {
				t.Fatalf("computeAdvertised: %v", err)
			}
			assertAddresses(t, got, tt.want)
		})
	}
}

// TestREQBrokerConfig030_DefaultRouteOnly checks that a wildcard listen with
// no advertise yields the default-route addresses at the listen port.
func TestREQBrokerConfig030_DefaultRouteOnly(t *testing.T) {
	routes := []netip.Addr{mustAddr(t, "192.0.2.20"), mustAddr(t, "2001:db8::20")}
	got, err := computeAdvertised(wildcardListen(17443), advertiseSpec{Kind: advertiseKindNone}, nil, routes)
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	assertAddresses(t, got, []AdvertisedAddr{
		directHostPort("192.0.2.20", 17443),
		directHostPort("2001:db8::20", 17443),
	})
}

// TestREQBrokerConfig030_PortOnly checks that a port-only advertise gives the
// default-route addresses that port.
func TestREQBrokerConfig030_PortOnly(t *testing.T) {
	routes := []netip.Addr{mustAddr(t, "192.0.2.20")}
	got, err := computeAdvertised(wildcardListen(17443), advertiseSpec{Kind: advertiseKindPort, Port: 18443}, nil, routes)
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	assertAddresses(t, got, []AdvertisedAddr{directHostPort("192.0.2.20", 18443)})
}

// TestREQBrokerConfig030_ExtraAppended checks that extra addresses are appended
// after the derived list.
func TestREQBrokerConfig030_ExtraAppended(t *testing.T) {
	routes := []netip.Addr{mustAddr(t, "192.0.2.20")}
	extra := []AdvertisedAddr{directAddr("b.vpn.example:18443")}
	got, err := computeAdvertised(wildcardListen(17443), advertiseSpec{Kind: advertiseKindPort, Port: 18443}, extra, routes)
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	assertAddresses(t, got, []AdvertisedAddr{
		directHostPort("192.0.2.20", 18443),
		directAddr("b.vpn.example:18443"),
	})
}

// TestREQBrokerConfig031_HostPortOnly checks that a host:port advertise yields
// only that item.
func TestREQBrokerConfig031_HostPortOnly(t *testing.T) {
	routes := []netip.Addr{mustAddr(t, "192.0.2.20")}
	got, err := computeAdvertised(wildcardListen(17443), advertiseSpec{Kind: advertiseKindHostPort, Host: "b.example", Port: 443}, nil, routes)
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	assertAddresses(t, got, []AdvertisedAddr{directHostPort("b.example", 443)})
}

// TestREQBrokerConfig031_HostOnly checks that a bare host advertise takes the
// listen port.
func TestREQBrokerConfig031_HostOnly(t *testing.T) {
	got, err := computeAdvertised(specificListen("192.0.2.20", 17443), advertiseSpec{Kind: advertiseKindHost, Host: "b.example"}, nil, nil)
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	assertAddresses(t, got, []AdvertisedAddr{directHostPort("b.example", 17443)})
}

// TestREQBrokerConfig031_ExtraAfterHost checks that extra addresses follow a
// configured host.
func TestREQBrokerConfig031_ExtraAfterHost(t *testing.T) {
	extra := []AdvertisedAddr{directAddr("b.vpn.example:17443")}
	got, err := computeAdvertised(specificListen("192.0.2.20", 17443), advertiseSpec{Kind: advertiseKindHost, Host: "b.example"}, extra, nil)
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	assertAddresses(t, got, []AdvertisedAddr{
		directHostPort("b.example", 17443),
		directAddr("b.vpn.example:17443"),
	})
}

// TestREQBrokerConfig035_SpecificListenFirst checks that a specific listen
// address becomes the first item, followed by the extra addresses.
func TestREQBrokerConfig035_SpecificListenFirst(t *testing.T) {
	extra := []AdvertisedAddr{directAddr("b.vpn.example:17443")}
	got, err := computeAdvertised(specificListen("192.0.2.20", 17443), advertiseSpec{Kind: advertiseKindNone}, extra, nil)
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	assertAddresses(t, got, []AdvertisedAddr{
		directHostPort("192.0.2.20", 17443),
		directAddr("b.vpn.example:17443"),
	})
}

// TestREQBrokerConfig032_CombinationErrorsNameTheKeys checks that an illegal
// combination returns ErrInvalidCombination and names both keys.
func TestREQBrokerConfig032_CombinationErrorsNameTheKeys(t *testing.T) {
	tests := []struct {
		name     string
		listen   listenAddr
		adv      advertiseSpec
		extra    []AdvertisedAddr
		wantKeys []string
	}{
		{
			name:     "specific listen with a port-only advertise",
			listen:   specificListen("192.0.2.20", 17443),
			adv:      advertiseSpec{Kind: advertiseKindPort, Port: 18443},
			wantKeys: []string{"broker.listen", "broker.advertise"},
		},
		{
			name:     "not listening with an advertise address",
			listen:   listenAddr{},
			adv:      advertiseSpec{Kind: advertiseKindHost, Host: "b.example"},
			wantKeys: []string{"broker.listen", "broker.advertise"},
		},
		{
			name:     "not listening with a port-only advertise",
			listen:   listenAddr{},
			adv:      advertiseSpec{Kind: advertiseKindPort, Port: 18443},
			wantKeys: []string{"broker.listen", "broker.advertise"},
		},
		{
			name:     "not listening with extra addresses",
			listen:   listenAddr{},
			adv:      advertiseSpec{Kind: advertiseKindNone},
			extra:    []AdvertisedAddr{directAddr("b.example:17443")},
			wantKeys: []string{"broker.listen", "broker.advertise_extra"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := computeAdvertised(tt.listen, tt.adv, tt.extra, nil)
			if !errors.Is(err, ErrInvalidCombination) {
				t.Fatalf("error = %v, want ErrInvalidCombination", err)
			}
			for _, key := range tt.wantKeys {
				if !strings.Contains(err.Error(), key) {
					t.Fatalf("error %q does not name %s", err, key)
				}
			}
		})
	}
}

// TestREQBrokerConfig033_ExtraAddresses checks that extra address items are
// parsed and joined with their ports.
func TestREQBrokerConfig033_ExtraAddresses(t *testing.T) {
	adv := advertiseSpec{Kind: advertiseKindPort, Port: 18443}
	extra, err := parseExtra([]string{"b.vpn.example", "198.51.100.7:8443", "[2001:db8::7]"}, adv, wildcardListen(17443))
	if err != nil {
		t.Fatalf("parseExtra: %v", err)
	}
	assertAddresses(t, extra, []AdvertisedAddr{
		directAddr("b.vpn.example:18443"),
		directAddr("198.51.100.7:8443"),
		directAddr("[2001:db8::7]:18443"),
	})
}

// TestREQBrokerConfig033_ExtraPortDefault checks which port an extra address
// item without a port takes.
func TestREQBrokerConfig033_ExtraPortDefault(t *testing.T) {
	tests := []struct {
		name   string
		adv    advertiseSpec
		listen listenAddr
		want   string
	}{
		{"advertise host:port wins", advertiseSpec{Kind: advertiseKindHostPort, Host: "b.example", Port: 443}, wildcardListen(17443), "b.vpn.example:443"},
		{"advertise port wins", advertiseSpec{Kind: advertiseKindPort, Port: 18443}, wildcardListen(17443), "b.vpn.example:18443"},
		{"listen port otherwise", advertiseSpec{Kind: advertiseKindNone}, wildcardListen(17443), "b.vpn.example:17443"},
		{"advertise host uses the listen port", advertiseSpec{Kind: advertiseKindHost, Host: "b.example"}, wildcardListen(17443), "b.vpn.example:17443"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseExtra([]string{"b.vpn.example"}, tt.adv, tt.listen)
			if err != nil {
				t.Fatalf("parseExtra: %v", err)
			}
			assertAddresses(t, got, []AdvertisedAddr{directAddr(tt.want)})
		})
	}
}

// TestREQBrokerConfig036_TooManyConfigured checks the eight-item cap across
// configured and default-route addresses.
func TestREQBrokerConfig036_TooManyConfigured(t *testing.T) {
	hostPort := advertiseSpec{Kind: advertiseKindHostPort, Host: "b.example", Port: 443}
	if _, err := computeAdvertised(wildcardListen(17443), hostPort, makeExtra(8), nil); !errors.Is(err, ErrTooManyAddresses) {
		t.Fatalf("host + 8 extra: error = %v, want ErrTooManyAddresses", err)
	} else if !strings.Contains(err.Error(), "broker.advertise_extra") {
		t.Fatalf("error %q does not name broker.advertise_extra", err)
	}
	if got, err := computeAdvertised(wildcardListen(17443), hostPort, makeExtra(7), nil); err != nil {
		t.Fatalf("host + 7 extra: %v", err)
	} else if len(got) != 8 {
		t.Fatalf("host + 7 extra: %d addresses, want 8", len(got))
	}

	specific := specificListen("192.0.2.20", 17443)
	if _, err := computeAdvertised(specific, advertiseSpec{Kind: advertiseKindNone}, makeExtra(8), nil); !errors.Is(err, ErrTooManyAddresses) {
		t.Fatalf("specific listen + 8 extra: error = %v, want ErrTooManyAddresses", err)
	}

	portOnly := advertiseSpec{Kind: advertiseKindPort, Port: 18443}
	got, err := computeAdvertised(wildcardListen(17443), portOnly, makeExtra(8), makeRoutes(3))
	if err != nil {
		t.Fatalf("port-only + 8 extra: %v", err)
	}
	if len(got) != 8 {
		t.Fatalf("port-only + 8 extra: %d addresses, want 8", len(got))
	}
	for _, a := range got {
		if !strings.HasPrefix(a.Addr, "extra") {
			t.Fatalf("port-only + 8 extra kept a default-route address: %v", got)
		}
	}
}

// TestREQBrokerConfig036_TruncateDefaultRoute checks that default-route
// addresses beyond the cap are dropped and every extra item is kept.
func TestREQBrokerConfig036_TruncateDefaultRoute(t *testing.T) {
	extra7 := makeExtra(7)
	got, err := computeAdvertised(wildcardListen(17443), advertiseSpec{Kind: advertiseKindNone}, extra7, makeRoutes(10))
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	if len(got) != 8 {
		t.Fatalf("%d addresses, want 8", len(got))
	}
	assertAddresses(t, got[:1], []AdvertisedAddr{directHostPort("192.0.2.1", 17443)})
	assertAddresses(t, got[1:], extra7)

	extra8 := makeExtra(8)
	got, err = computeAdvertised(wildcardListen(17443), advertiseSpec{Kind: advertiseKindNone}, extra8, makeRoutes(10))
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	assertAddresses(t, got, extra8)

	got, err = computeAdvertised(wildcardListen(17443), advertiseSpec{Kind: advertiseKindNone}, nil, makeRoutes(10))
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	if len(got) != 8 {
		t.Fatalf("%d addresses, want 8", len(got))
	}

	got, err = computeAdvertised(wildcardListen(17443), advertiseSpec{Kind: advertiseKindNone}, extra7, makeRoutes(3))
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	if len(got) != 8 {
		t.Fatalf("%d addresses, want 8", len(got))
	}
}

// TestConfigAdvertisedOrderAndDedup checks that the list keeps its order and
// removes duplicates.
func TestConfigAdvertisedOrderAndDedup(t *testing.T) {
	routes := []netip.Addr{mustAddr(t, "192.0.2.20")}
	extra := []AdvertisedAddr{
		directAddr("192.0.2.20:17443"),
		directAddr("b.example:17443"),
		directAddr("b.example:17443"),
	}
	got, err := computeAdvertised(wildcardListen(17443), advertiseSpec{Kind: advertiseKindNone}, extra, routes)
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	assertAddresses(t, got, []AdvertisedAddr{
		directAddr("192.0.2.20:17443"),
		directAddr("b.example:17443"),
	})
}

// TestParseAdvertise checks the accepted and rejected broker.advertise
// spellings.
func TestParseAdvertise(t *testing.T) {
	tests := []struct {
		in      string
		want    advertiseSpec
		wantErr error
	}{
		{in: "", want: advertiseSpec{Kind: advertiseKindNone}},
		{in: "b.example", want: advertiseSpec{Kind: advertiseKindHost, Host: "b.example"}},
		{in: "b.example:443", want: advertiseSpec{Kind: advertiseKindHostPort, Host: "b.example", Port: 443}},
		{in: "_dmz.example:443", want: advertiseSpec{Kind: advertiseKindHostPort, Host: "_dmz.example", Port: 443}},
		{in: "192.0.2.20:443", want: advertiseSpec{Kind: advertiseKindHostPort, Host: "192.0.2.20", Port: 443}},
		{in: "[2001:0db8::1]:443", want: advertiseSpec{Kind: advertiseKindHostPort, Host: "2001:db8::1", Port: 443}},
		{in: "[2001:db8::1]", want: advertiseSpec{Kind: advertiseKindHost, Host: "2001:db8::1"}},
		{in: ":443", want: advertiseSpec{Kind: advertiseKindPort, Port: 443}},
		{in: "0.0.0.0:443", wantErr: ErrInvalidValue},
		{in: "[::]:443", wantErr: ErrInvalidValue},
		{in: "[::]", wantErr: ErrInvalidValue},
		{in: "2001:db8::1:443", wantErr: ErrInvalidValue},
		{in: "2001:db8::1", wantErr: ErrInvalidValue},
		{in: "[fe80::1%en0]", wantErr: ErrInvalidValue},
		{in: ":0", wantErr: ErrInvalidValue},
		{in: ":65536", wantErr: ErrInvalidValue},
		{in: ":abc", wantErr: ErrInvalidValue},
		{in: "b.example:0", wantErr: ErrInvalidValue},
		{in: "b.example:65536", wantErr: ErrInvalidValue},
		{in: "b.example:abc", wantErr: ErrInvalidValue},
		{in: "b.example:", wantErr: ErrInvalidValue},
		{in: "bad host:443", wantErr: ErrInvalidValue},
		{in: "relay://b.example:443", wantErr: ErrInvalidValue},
		{in: "h.example.:443", want: advertiseSpec{Kind: advertiseKindHostPort, Host: "h.example.", Port: 443}},
		{in: "h.example..:443", wantErr: ErrInvalidValue},
		{in: "-h.example:443", wantErr: ErrInvalidValue},
		{in: strings.Repeat("a", 64) + ".example:443", wantErr: ErrInvalidValue},
		{in: strings.Repeat("a", 63) + ".example:443", want: advertiseSpec{Kind: advertiseKindHostPort, Host: strings.Repeat("a", 63) + ".example", Port: 443}},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			got, err := parseAdvertise(tt.in)
			if tt.wantErr != nil {
				if err == nil {
					t.Fatalf("parseAdvertise(%q) succeeded, want an error", tt.in)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseAdvertise(%q): %v", tt.in, err)
			}
			if got != tt.want {
				t.Fatalf("parseAdvertise(%q) = %+v, want %+v", tt.in, got, tt.want)
			}
		})
	}
}

// TestValidDialHostTrailingDot checks that one trailing dot is accepted and two
// are rejected.
func TestValidDialHostTrailingDot(t *testing.T) {
	tests := []struct {
		host string
		want bool
	}{
		{"h.example.", true},
		{"h.example..", false},
		{"h.example", true},
		{".", false},
		{"..", false},
	}
	for _, tt := range tests {
		if got := ValidDialHost(tt.host); got != tt.want {
			t.Fatalf("ValidDialHost(%q) = %v, want %v", tt.host, got, tt.want)
		}
	}
}

// TestParseExtraRejectsInvalidItems checks that parseExtra rejects invalid
// broker.advertise_extra items.
func TestParseExtraRejectsInvalidItems(t *testing.T) {
	adv := advertiseSpec{Kind: advertiseKindNone}
	listen := wildcardListen(17443)
	tests := []struct {
		name    string
		item    string
		wantErr error
	}{
		{"empty", "", ErrInvalidValue},
		{"port only", ":8443", ErrInvalidValue},
		{"wildcard", "0.0.0.0:8443", ErrInvalidValue},
		{"unbracketed IPv6", "2001:db8::1", ErrInvalidValue},
		{"unbracketed IPv6 with port", "2001:db8::1:8443", ErrInvalidValue},
		{"prefixed item", "relay://b.example", ErrInvalidValue},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseExtra([]string{tt.item}, adv, listen)
			if err == nil {
				t.Fatalf("parseExtra(%q) succeeded, want an error", tt.item)
			}
		})
	}
}

// TestNeedsRoutes checks which listen and advertise combinations need the
// default-route addresses.
func TestNeedsRoutes(t *testing.T) {
	tests := []struct {
		name   string
		listen listenAddr
		adv    advertiseSpec
		want   bool
	}{
		{"wildcard with no advertise", wildcardListen(17443), advertiseSpec{Kind: advertiseKindNone}, true},
		{"wildcard with a port", wildcardListen(17443), advertiseSpec{Kind: advertiseKindPort, Port: 18443}, true},
		{"wildcard with a host", wildcardListen(17443), advertiseSpec{Kind: advertiseKindHost, Host: "b.example"}, false},
		{"specific with no advertise", specificListen("192.0.2.20", 17443), advertiseSpec{Kind: advertiseKindNone}, false},
		{"not listening", listenAddr{}, advertiseSpec{Kind: advertiseKindNone}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := needsRoutes(tt.listen, tt.adv); got != tt.want {
				t.Fatalf("needsRoutes = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestREQBrokerDiscovery016_ReenumerateChanges checks that a changed
// default-route enumeration produces a different advertised list.
func TestREQBrokerDiscovery016_ReenumerateChanges(t *testing.T) {
	first := []netip.Addr{mustAddr(t, "198.51.100.4")}
	second := []netip.Addr{mustAddr(t, "198.51.100.9")}
	listen := wildcardListen(17443)
	adv := advertiseSpec{Kind: advertiseKindNone}

	before, err := computeAdvertised(listen, adv, nil, first)
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	after, err := computeAdvertised(listen, adv, nil, second)
	if err != nil {
		t.Fatalf("computeAdvertised: %v", err)
	}
	if sameAddresses(before, after) {
		t.Fatalf("address lists are equal after the default route changed: %v", before)
	}
	assertAddresses(t, before, []AdvertisedAddr{directHostPort("198.51.100.4", 17443)})
	assertAddresses(t, after, []AdvertisedAddr{directHostPort("198.51.100.9", 17443)})
}

// TestSameAddressesIgnoresNilVersusEmpty checks that nil and empty address
// lists compare equal.
func TestSameAddressesIgnoresNilVersusEmpty(t *testing.T) {
	if !sameAddresses(nil, []AdvertisedAddr{}) {
		t.Fatal("nil and empty lists must compare equal")
	}
}

// TestSplitAdvertiseHostPortIPv6Errors checks that each of the five malformed
// bracketed IPv6 advertise forms is reported and a well-formed one still
// parses.
func TestSplitAdvertiseHostPortIPv6Errors(t *testing.T) {
	host, port, hasPort, err := splitAdvertiseHostPort("[2001:db8::1]:8443")
	if err != nil {
		t.Fatalf("splitAdvertiseHostPort(bracketed IPv6): %v", err)
	}
	if host != "2001:db8::1" || port != 8443 || !hasPort {
		t.Fatalf("splitAdvertiseHostPort(bracketed IPv6) = %q, %d, %v", host, port, hasPort)
	}

	bad := []struct {
		in   string
		want string
	}{
		{"[2001:db8::1", "missing the closing bracket"},
		{"[2001:db8::1]x", `unexpected "x" after the IPv6 address`},
		{"[2001:db8::1]:", "port must not be empty"},
		{"[2001:db8::1]:abc", `port "abc" must be a decimal number`},
		{"[192.0.2.1]:443", "invalid IPv6 address"},
	}
	for _, tc := range bad {
		_, _, _, err := splitAdvertiseHostPort(tc.in)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("splitAdvertiseHostPort(%q) error = %v, want %q", tc.in, err, tc.want)
		}
	}
}

// TestParseIPv6HostAcceptsOnlyIPv6 checks that parseIPv6Host accepts IPv6
// literals and canonicalises them.
func TestParseIPv6HostAcceptsOnlyIPv6(t *testing.T) {
	if got, err := parseIPv6Host("2001:db8::1"); err != nil || got != "2001:db8::1" {
		t.Fatalf("parseIPv6Host(2001:db8::1) = %q, %v", got, err)
	}
	for _, in := range []string{"192.0.2.1", "b.example"} {
		if _, err := parseIPv6Host(in); err == nil || !strings.Contains(err.Error(), "invalid IPv6 address") {
			t.Errorf("parseIPv6Host(%q) = %v, want the invalid-IPv6 error", in, err)
		}
	}
}

// TestValidDialHostAcceptsIPLiterals checks that ValidDialHost accepts an IP
// literal through its fast path and still rejects the malformed inputs the
// label rules catch.
func TestValidDialHostAcceptsIPLiterals(t *testing.T) {
	for _, host := range []string{"192.0.2.1", "2001:db8::1"} {
		if !ValidDialHost(host) {
			t.Errorf("ValidDialHost(%q) = false, want true for an IP literal", host)
		}
	}
	for _, host := range []string{"", "a..b", "-a.example", "a-.example"} {
		if ValidDialHost(host) {
			t.Errorf("ValidDialHost(%q) = true, want false", host)
		}
	}
}

// TestJoinHostPortFormatsHosts checks that joinHostPort brackets an IPv6 host
// and leaves a domain name alone.
func TestJoinHostPortFormatsHosts(t *testing.T) {
	cases := []struct {
		host string
		port int
		want string
	}{
		{"2001:db8::1", 8443, "[2001:db8::1]:8443"},
		{"b.example", 443, "b.example:443"},
	}
	for _, tc := range cases {
		if got := joinHostPort(tc.host, tc.port); got != tc.want {
			t.Errorf("joinHostPort(%q, %d) = %q, want %q", tc.host, tc.port, got, tc.want)
		}
	}
}

// TestPrefixedAdvertiseIsInvalidValue checks that a "kind://" prefix is rejected
// as an invalid address spelling by parseAdvertise, validateExtraItem and Set.
func TestPrefixedAdvertiseIsInvalidValue(t *testing.T) {
	prefixed := []string{
		"relay://b.example:443",
		"direct://b.example",
		"relay://[2001:db8::1]:443",
	}
	for _, in := range prefixed {
		_, err := parseAdvertise(in)
		if err == nil {
			t.Fatalf("parseAdvertise(%q) accepted a prefixed address", in)
		}
		if strings.Contains(strings.ToLower(err.Error()), "kind") {
			t.Fatalf("parseAdvertise(%q) still classifies the prefix as an address kind: %v", in, err)
		}
		if err := validateExtraItem(in); err == nil {
			t.Fatalf("validateExtraItem(%q) accepted a prefixed address", in)
		}
	}

	c, path := newValueCore(t, "", "")
	installCoreForTest(t, c)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		key string
		v   Value
	}{
		{"broker.advertise", stringValue("relay://b.example:443")},
		{"broker.advertise_extra", stringListValue([]string{"relay://b.example"})},
	}
	for _, tt := range tests {
		if _, err := Set(Actor{}, tt.key, tt.v); !errors.Is(err, ErrInvalidValue) {
			t.Fatalf("Set(%s, prefixed) error = %v, want ErrInvalidValue", tt.key, err)
		}
		v, err := Get(tt.key)
		if err != nil {
			t.Fatal(err)
		}
		if tt.key == "broker.advertise" {
			if v.String != "" {
				t.Fatalf("broker.advertise = %q after a rejected prefixed value", v.String)
			}
		} else if len(v.Strings) != 0 {
			t.Fatalf("broker.advertise_extra = %v after a rejected prefixed value", v.Strings)
		}
	}

	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatalf("the config file changed after rejected prefixed values:\n%s", after)
	}
}

// TestPrefixedAdvertiseRejectedAtLoad checks that loading a configuration file
// with a prefixed address fails with ErrInvalidValue.
func TestPrefixedAdvertiseRejectedAtLoad(t *testing.T) {
	home := t.TempDir()
	c := newCore()
	c.skipDataCheck = true
	c.noBackground = true
	c.checkRuntime = func() (string, error) { return filepath.Join(home, "run"), nil }
	c.homeDir = func() (string, error) { return home, nil }
	c.hostname = func() (string, error) { return "hostA", nil }
	c.accountName = func() (string, error) { return "tester", nil }
	c.routesSrc = watchTestRoutes{}

	dir := filepath.Join(home, ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("broker:\n  advertise: \"relay://b.example:443\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)

	err := c.load(ModeUser, "")
	if !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("load with a prefixed broker.advertise error = %v, want ErrInvalidValue", err)
	}
}

// TestRelayItemsOnePerRegisteringEntry checks that only entries set to register
// contribute an item, in entry order.
func TestRelayItemsOnePerRegisteringEntry(t *testing.T) {
	entries := []RelayEntry{
		{Name: "home", Address: "relay1.example:443", Register: true},
		{Name: "office", Address: "relay2.example:443", Register: false},
		{Name: "vpn", Address: "relay3.example:443", Register: true},
	}
	got := relayItems(entries, testFingerprint(1))
	if len(got) != 2 {
		t.Fatalf("%d relay items, want 2: %v", len(got), got)
	}
	for i, want := range []string{"relay1.example:443", "relay3.example:443"} {
		if got[i].Kind != AdvertisedKindRelay {
			t.Fatalf("item %d has kind %q, want %q", i, got[i].Kind, AdvertisedKindRelay)
		}
		relay, _, err := relayaddr.Parse(got[i].Addr)
		if err != nil {
			t.Fatalf("parse item %d %q: %v", i, got[i].Addr, err)
		}
		if relay != want {
			t.Fatalf("item %d names relay %q, want %q", i, relay, want)
		}
	}
}

// TestRelayItemsAddressCarriesTheRendezvousID checks that each item parses back
// to the entry's address with the rendezvous id derived from the fingerprint.
func TestRelayItemsAddressCarriesTheRendezvousID(t *testing.T) {
	fp := testFingerprint(7)
	entries := []RelayEntry{{Name: "home", Address: "relay.example:443", Register: true}}
	got := relayItems(entries, fp)
	if len(got) != 1 {
		t.Fatalf("%d relay items, want 1: %v", len(got), got)
	}
	if !relayaddr.Matches(got[0].Addr, fp) {
		t.Fatalf("item %q does not match the fingerprint", got[0].Addr)
	}
	wantID, err := relayaddr.ID(entries[0].Address, fp)
	if err != nil {
		t.Fatalf("relayaddr.ID: %v", err)
	}
	if _, id, err := relayaddr.Parse(got[0].Addr); err != nil {
		t.Fatalf("parse %q: %v", got[0].Addr, err)
	} else if id != wantID {
		t.Fatalf("item %q carries id %q, want %q", got[0].Addr, id, wantID)
	}
}

// TestRelayItemsIDsDifferBetweenRelays checks that two relays yield different
// rendezvous ids under one fingerprint.
func TestRelayItemsIDsDifferBetweenRelays(t *testing.T) {
	fp := testFingerprint(3)
	got := relayItems([]RelayEntry{
		{Name: "a", Address: "relay1.example:443", Register: true},
		{Name: "b", Address: "relay2.example:443", Register: true},
	}, fp)
	if len(got) != 2 {
		t.Fatalf("%d relay items, want 2: %v", len(got), got)
	}
	_, first, err := relayaddr.Parse(got[0].Addr)
	if err != nil {
		t.Fatalf("parse %q: %v", got[0].Addr, err)
	}
	_, second, err := relayaddr.Parse(got[1].Addr)
	if err != nil {
		t.Fatalf("parse %q: %v", got[1].Addr, err)
	}
	if first == second {
		t.Fatalf("two relays share the rendezvous id %q", first)
	}
}

// TestRelayItemsDeterministic checks that the same entries and fingerprint give
// the same list.
func TestRelayItemsDeterministic(t *testing.T) {
	entries := []RelayEntry{
		{Name: "home", Address: "relay1.example:443", Register: true},
		{Name: "vpn", Address: "relay2.example:443", Register: true},
	}
	fp := testFingerprint(9)
	first := relayItems(entries, fp)
	second := relayItems(entries, fp)
	if !sameAddresses(first, second) {
		t.Fatalf("relay items differ: %v and %v", first, second)
	}
}

// TestRelayItemsDifferentFingerprintChangesIDs checks that another fingerprint
// changes every rendezvous id.
func TestRelayItemsDifferentFingerprintChangesIDs(t *testing.T) {
	entries := []RelayEntry{{Name: "home", Address: "relay.example:443", Register: true}}
	first := relayItems(entries, testFingerprint(1))
	second := relayItems(entries, testFingerprint(2))
	if len(first) != 1 || len(second) != 1 {
		t.Fatalf("relay items = %v and %v, want one each", first, second)
	}
	_, firstID, err := relayaddr.Parse(first[0].Addr)
	if err != nil {
		t.Fatalf("parse %q: %v", first[0].Addr, err)
	}
	_, secondID, err := relayaddr.Parse(second[0].Addr)
	if err != nil {
		t.Fatalf("parse %q: %v", second[0].Addr, err)
	}
	if firstID == secondID {
		t.Fatalf("fingerprints share the rendezvous id %q", firstID)
	}
}

// TestRelayItemsNoneRegisteringIsNil checks that no registering entry gives a
// nil list.
func TestRelayItemsNoneRegisteringIsNil(t *testing.T) {
	entries := []RelayEntry{{Name: "home", Address: "relay.example:443", Register: false}}
	if got := relayItems(entries, testFingerprint(1)); got != nil {
		t.Fatalf("relay items = %v, want nil", got)
	}
}

// TestRelayItemsSkipsEntryWithoutID checks that an entry whose rendezvous id
// cannot be derived contributes no item.
func TestRelayItemsSkipsEntryWithoutID(t *testing.T) {
	entries := []RelayEntry{
		{Name: "bad", Address: "not-an-address", Register: true},
		{Name: "good", Address: "relay.example:443", Register: true},
	}
	got := relayItems(entries, testFingerprint(1))
	if len(got) != 1 {
		t.Fatalf("%d relay items, want 1: %v", len(got), got)
	}
	if !relayaddr.Matches(got[0].Addr, testFingerprint(1)) {
		t.Fatalf("item %q does not match the fingerprint", got[0].Addr)
	}
}
