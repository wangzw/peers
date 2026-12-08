package link

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

const orderTestID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func orderRelayAddr(relay string) string {
	return relayaddr.Format(relay, orderTestID)
}

func mustCIDR(t *testing.T, s string) *net.IPNet {
	t.Helper()
	_, network, err := net.ParseCIDR(s)
	if err != nil {
		t.Fatalf("net.ParseCIDR(%q): %v", s, err)
	}
	return network
}

func assertAddresses(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("orderCandidates returned %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("orderCandidates returned %v, want %v", got, want)
		}
	}
}

// TestOrderCandidatesWalkthrough checks that the last connected address goes
// first, then the address on a local network, then the rest.
func TestOrderCandidatesWalkthrough(t *testing.T) {
	relayOne := orderRelayAddr("r1.example:17444")
	relayTwo := orderRelayAddr("r2.example:17444")
	addrs := []string{"203.0.113.5:17443", "10.0.0.5:17443", relayOne, relayTwo}
	local := []*net.IPNet{mustCIDR(t, "10.0.0.0/24")}

	got := orderCandidates(addrs, "203.0.113.5:17443", local)
	assertAddresses(t, got, []string{"203.0.113.5:17443", "10.0.0.5:17443", relayOne, relayTwo})

	got = orderCandidates(addrs, "", local)
	assertAddresses(t, got, []string{"10.0.0.5:17443", "203.0.113.5:17443", relayOne, relayTwo})

	// A last connected relay address goes first among the relay candidates.
	got = orderCandidates(addrs, relayTwo, local)
	assertAddresses(t, got, []string{"10.0.0.5:17443", "203.0.113.5:17443", relayTwo, relayOne})
}

// TestOrderCandidatesLastNotInList checks that the last connected address is
// kept when it is not a candidate and is not duplicated when it is one.
func TestOrderCandidatesLastNotInList(t *testing.T) {
	addrs := []string{"198.51.100.7:17443"}
	local := []*net.IPNet{mustCIDR(t, "10.0.0.0/24")}

	got := orderCandidates(addrs, "203.0.113.5:17443", local)
	assertAddresses(t, got, []string{"203.0.113.5:17443", "198.51.100.7:17443"})

	got = orderCandidates(addrs, "198.51.100.7:17443", local)
	assertAddresses(t, got, []string{"198.51.100.7:17443"})

	relayLast := orderRelayAddr("r9.example:17444")
	got = orderCandidates(addrs, relayLast, local)
	assertAddresses(t, got, []string{"198.51.100.7:17443", relayLast})
}

// TestOrderCandidatesNamesAndIPv6 checks that host names and malformed
// addresses fall in the rest group while a bracketed local IPv6 literal does
// not.
func TestOrderCandidatesNamesAndIPv6(t *testing.T) {
	relayCand := orderRelayAddr("r1.example:17444")
	addrs := []string{"a.example:1", "[fd00::5]:1", "not-a-host-port", "203.0.113.5:1", relayCand}
	local := []*net.IPNet{mustCIDR(t, "fd00::/64")}

	got := orderCandidates(addrs, "", local)
	assertAddresses(t, got, []string{"[fd00::5]:1", "a.example:1", "not-a-host-port", "203.0.113.5:1", relayCand})
}

// TestOrderCandidatesRelayDedupAndSkip checks that relay candidates are
// deduplicated by the relay and id Parse gives them, and that one Parse refuses
// is dropped.
func TestOrderCandidatesRelayDedupAndSkip(t *testing.T) {
	canonical := orderRelayAddr("r1.example:17444")
	upper := "RELAY://r1.example:17444/" + orderTestID
	invalid := "relay://r1.example:17444/short"

	got := orderCandidates([]string{canonical, upper, invalid}, "", nil)
	assertAddresses(t, got, []string{canonical})
}

// TestOrderCandidatesInGrace checks that a round inside the grace period tries
// the address of the last link first, compared as orderRelayCandidates does,
// and then the rest in today's order without it.
func TestOrderCandidatesInGrace(t *testing.T) {
	relayOne := orderRelayAddr("r1.example:17444")
	relayTwo := orderRelayAddr("r2.example:17444")
	direct := "203.0.113.5:17443"
	local := []*net.IPNet{mustCIDR(t, "10.0.0.0/24")}
	usable := func(string) bool { return true }

	got := orderCandidatesInGrace([]string{direct, relayOne, relayTwo}, relayTwo, local, usable)
	assertAddresses(t, got, []string{relayTwo, direct, relayOne})

	// The same relay and rendezvous id in another spelling designates the same
	// candidate, which is not tried again after the first place.
	upper := "RELAY://R1.EXAMPLE:17444/" + strings.ToUpper(orderTestID)
	got = orderCandidatesInGrace([]string{relayOne}, upper, local, usable)
	assertAddresses(t, got, []string{upper})
}

// TestOrderCandidatesInGraceFallsBack checks that a last address that is not a
// candidate, or a relay reported unusable, keeps today's order.
func TestOrderCandidatesInGraceFallsBack(t *testing.T) {
	relayOne := orderRelayAddr("r1.example:17444")
	relayTwo := orderRelayAddr("r2.example:17444")
	direct := "203.0.113.5:17443"
	local := []*net.IPNet{mustCIDR(t, "10.0.0.0/24")}
	usable := func(string) bool { return true }
	unusable := func(string) bool { return false }

	addrs := []string{direct, relayOne}

	got := orderCandidatesInGrace(addrs, relayTwo, local, usable)
	assertAddresses(t, got, orderCandidates(addrs, relayTwo, local))

	got = orderCandidatesInGrace(addrs, relayOne, local, unusable)
	assertAddresses(t, got, orderCandidates(addrs, relayOne, local))

	got = orderCandidatesInGrace(addrs, "", local, usable)
	assertAddresses(t, got, orderCandidates(addrs, "", local))
}

// TestBackoffDelaySequence checks that the delay doubles from min to max and
// never wraps around.
func TestBackoffDelaySequence(t *testing.T) {
	const min, max = time.Second, 60 * time.Second
	want := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		32 * time.Second,
		60 * time.Second,
		60 * time.Second,
		60 * time.Second,
	}
	for failures, w := range want {
		if got := backoffDelay(failures, min, max); got != w {
			t.Fatalf("backoffDelay(%d, %v, %v) = %v, want %v", failures, min, max, got, w)
		}
	}
	if got := backoffDelay(200, min, max); got != max {
		t.Fatalf("backoffDelay(200, %v, %v) = %v, want %v", min, max, got, max)
	}
}

// TestBackoffDelayMaxBelowMin checks that a max below min still returns min.
func TestBackoffDelayMaxBelowMin(t *testing.T) {
	if got := backoffDelay(3, 5*time.Second, time.Second); got != 5*time.Second {
		t.Fatalf("backoffDelay(3, 5s, 1s) = %v, want 5s", got)
	}
}
