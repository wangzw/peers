package link

import (
	"net"
	"os"
	"strings"
	"testing"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

const startupTestRelayHost = "relay.example:17443"

func startupTestRelay(id string) string {
	return relayaddr.Format(startupTestRelayHost, strings.Repeat(id, relayaddr.IDLength))
}

func startupTestLocalNet(t *testing.T, cidr string) *net.IPNet {
	t.Helper()
	_, network, err := net.ParseCIDR(cidr)
	if err != nil {
		t.Fatalf("ParseCIDR(%q): %v", cidr, err)
	}
	return network
}

// TestPassesStartupTest covers each rule of the startup test and each kind of
// address that fails it.
func TestPassesStartupTest(t *testing.T) {
	t.Parallel()

	relayOne := startupTestRelay("a")
	relayTwo := startupTestRelay("b")
	relayUnusable := relayaddr.Format("other.example:17443", strings.Repeat("a", relayaddr.IDLength))
	localV4 := []*net.IPNet{startupTestLocalNet(t, "10.0.0.0/24")}
	localV6 := []*net.IPNet{startupTestLocalNet(t, "fd00::/64")}
	sharedLocal := []*net.IPNet{startupTestLocalNet(t, "100.64.0.0/10")}
	unusable := func(string) bool { return false }

	cases := []struct {
		name         string
		addr         string
		relationship []string
		last         string
		local        []*net.IPNet
		usable       func(relay string) bool
		want         bool
	}{
		{name: "loopback ipv4", addr: "127.0.0.1:17443", want: true},
		{name: "loopback ipv6", addr: "[::1]:17443", want: true},
		{name: "localhost name", addr: "localhost:17443", want: true},
		{name: "single label name", addr: "myhost:17443", want: true},
		{name: "local suffix name", addr: "node.local:17443", want: true},
		{name: "localhost suffix name", addr: "app.localhost:17443", want: true},
		{name: "home arpa name", addr: "gw.home.arpa:17443", want: true},
		{name: "domain name", addr: "peer.example.test:17443", want: true},
		{name: "domain name upper case trailing dot", addr: "Peer.Example.TEST.:17443", want: true},
		{name: "globally routable ipv4", addr: "203.0.113.20:17443", want: true},
		{name: "globally routable ipv6", addr: "[2606:4700:4700::1111]:17443", want: true},
		{name: "private ipv4", addr: "10.0.0.5:17443", want: false},
		{name: "private ipv4 192", addr: "192.168.1.5:17443", want: false},
		{name: "shared address", addr: "100.64.0.5:17443", want: false},
		{name: "link local", addr: "169.254.1.1:17443", want: false},
		{name: "unique local", addr: "[fd00::1]:17443", want: false},
		{name: "unspecified ipv4", addr: "0.0.0.0:17443", want: false},
		{name: "unspecified ipv6", addr: "[::]:17443", want: false},
		{name: "multicast", addr: "224.0.0.1:17443", want: false},
		{name: "mapped loopback", addr: "[::ffff:127.0.0.1]:17443", want: true},
		{name: "mapped private", addr: "[::ffff:10.0.0.5]:17443", want: false},
		{name: "mapped globally routable", addr: "[::ffff:203.0.113.20]:17443", want: true},
		{name: "mapped shared", addr: "[::ffff:100.64.0.5]:17443", want: false},
		{name: "private in local network", addr: "10.0.0.5:17443", local: localV4, want: true},
		{name: "private outside local network", addr: "10.1.0.5:17443", local: localV4, want: false},
		{name: "mapped in local network", addr: "[::ffff:10.0.0.5]:17443", local: localV4, want: true},
		{name: "ipv6 in local network", addr: "[fd00::5]:17443", local: localV6, want: true},
		{name: "private in relationship", addr: "10.9.8.7:17443", relationship: []string{"10.9.8.7:17443"}, want: true},
		{name: "relationship canonical spelling", addr: "10.9.8.7:17443", relationship: []string{"[::ffff:10.9.8.7]:17443"}, want: true},
		{name: "relationship canonical ipv6", addr: "[fd00::1]:17443", relationship: []string{"[fd00:0:0:0:0:0:0:1]:17443"}, want: true},
		{name: "shared in relationship", addr: "100.64.0.5:17443", relationship: []string{"100.64.0.5:17443"}, want: true},
		{name: "shared in local network", addr: "100.64.0.5:17443", local: sharedLocal, want: true},
		{name: "private last", addr: "10.7.6.5:17443", last: "10.7.6.5:17443", want: true},
		{name: "last canonical spelling", addr: "10.7.6.5:17443", last: "[::ffff:10.7.6.5]:17443", want: true},
		{name: "shared last", addr: "100.64.1.5:17443", last: "100.64.1.5:17443", want: true},
		{name: "relay usable", addr: relayOne, want: true},
		{name: "relay usable other id", addr: relayTwo, want: true},
		{name: "relay at unusable relay", addr: relayUnusable, want: false},
		{name: "relay in relationship at unusable relay", addr: relayOne, relationship: []string{relayOne}, usable: unusable, want: false},
		{name: "relay last at unusable relay", addr: relayOne, last: relayOne, usable: unusable, want: false},
		{name: "relay in relationship at usable relay", addr: relayOne, relationship: []string{relayOne}, want: true},
		{name: "malformed relay", addr: "relay://not-valid", want: false},
		{name: "relay missing id", addr: "relay://" + startupTestRelayHost + "/", want: false},
		{name: "relay short id", addr: "relay://" + startupTestRelayHost + "/short", want: false},
		{name: "empty address", addr: "", want: false},
		{name: "missing port", addr: "203.0.113.20", want: false},
	}
	if host, err := os.Hostname(); err == nil && host != "" {
		cases = append(cases, struct {
			name         string
			addr         string
			relationship []string
			last         string
			local        []*net.IPNet
			usable       func(relay string) bool
			want         bool
		}{name: "host own name", addr: host + ":17443", want: true})
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			usable := tc.usable
			if usable == nil {
				usable = func(relay string) bool { return relay == startupTestRelayHost }
			}
			got := passesStartupTest(tc.addr, tc.relationship, tc.last, tc.local, usable)
			if got != tc.want {
				t.Fatalf("passesStartupTest(%q, relationship %v, last %q) = %v, want %v", tc.addr, tc.relationship, tc.last, got, tc.want)
			}
		})
	}
}

// TestPassesStartupTestRelayCanonical checks that a relay address in another
// spelling asks Relays.Usable about the relay's canonical host:port.
func TestPassesStartupTestRelayCanonical(t *testing.T) {
	t.Parallel()
	addr := "RELAY://" + startupTestRelayHost + "/" + strings.ToUpper(strings.Repeat("a", relayaddr.IDLength))
	var asked []string
	got := passesStartupTest(addr, nil, "", nil, func(relay string) bool {
		asked = append(asked, relay)
		return relay == startupTestRelayHost
	})
	if !got {
		t.Fatalf("passesStartupTest(%q) = false, want true", addr)
	}
	if len(asked) != 1 || asked[0] != startupTestRelayHost {
		t.Fatalf("Relays.Usable asked about %v, want [%s]", asked, startupTestRelayHost)
	}
}
