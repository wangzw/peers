package link

import (
	"net"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// orderCandidates returns the dial order for one round: every direct candidate
// before every relay candidate, each group with its last connected address
// first. A relay candidate that does not parse, or that repeats another one's
// relay and rendezvous id, is dropped.
func orderCandidates(addrs []string, last string, local []*net.IPNet) []string {
	direct, relay := splitCandidates(addrs)
	out := orderDirectCandidates(direct, last, local)
	return append(out, orderRelayCandidates(relay, last)...)
}

func orderCandidatesInGrace(addrs []string, last string, local []*net.IPNet, usable func(relay string) bool) []string {
	rest, ok := withoutLastCandidate(addrs, last, usable)
	if !ok {
		return orderCandidates(addrs, last, local)
	}
	out := make([]string, 0, len(addrs)+1)
	out = append(out, last)
	return append(out, orderCandidates(rest, "", local)...)
}

func withoutLastCandidate(addrs []string, last string, usable func(relay string) bool) ([]string, bool) {
	if last == "" {
		return nil, false
	}
	if !isRelayAddress(last) {
		rest := make([]string, 0, len(addrs))
		found := false
		for _, addr := range addrs {
			if addr == last {
				found = true
				continue
			}
			rest = append(rest, addr)
		}
		if !found {
			return nil, false
		}
		return rest, true
	}

	relay, id, err := relayaddr.Parse(last)
	if err != nil {
		return nil, false
	}
	key := relayCandidateKey{relay: relay, id: id}
	rest := make([]string, 0, len(addrs))
	found := false
	for _, addr := range addrs {
		r, i, err := relayaddr.Parse(addr)
		candidateKey := relayCandidateKey{relay: r, id: i}
		if err == nil && candidateKey == key {
			found = true
			continue
		}
		rest = append(rest, addr)
	}
	if !found || !usable(relay) {
		return nil, false
	}
	return rest, true
}

// orderDirectCandidates orders direct candidates: the last connected address
// first when it is direct, even when the list does not hold it, then the
// addresses on a local network, then the rest.
func orderDirectCandidates(addrs []string, last string, local []*net.IPNet) []string {
	seen := make(map[string]struct{}, len(addrs)+1)
	out := make([]string, 0, len(addrs)+1)
	add := func(addr string) {
		if _, ok := seen[addr]; ok {
			return
		}
		seen[addr] = struct{}{}
		out = append(out, addr)
	}

	if last != "" && !isRelayAddress(last) {
		add(last)
	}

	sameNet := make([]string, 0, len(addrs))
	rest := make([]string, 0, len(addrs))
	for _, addr := range addrs {
		if isLocalAddress(addr, local) {
			sameNet = append(sameNet, addr)
		} else {
			rest = append(rest, addr)
		}
	}
	for _, addr := range sameNet {
		add(addr)
	}
	for _, addr := range rest {
		add(addr)
	}
	return out
}

func splitCandidates(addrs []string) (direct, relay []string) {
	for _, addr := range addrs {
		if isRelayAddress(addr) {
			relay = append(relay, addr)
		} else {
			direct = append(direct, addr)
		}
	}
	return direct, relay
}

// relayCandidateKey identifies a relay candidate by what Parse gives it: the
// relay's canonical host:port and the rendezvous id.
type relayCandidateKey struct {
	relay string
	id    string
}

// orderRelayCandidates orders relay candidates: the last connected address
// first when it is a relay address, even when the list does not hold it, then
// the rest in pairing's order.
func orderRelayCandidates(addrs []string, last string) []string {
	seen := make(map[relayCandidateKey]struct{}, len(addrs)+1)
	out := make([]string, 0, len(addrs)+1)
	add := func(addr string) {
		relay, id, err := relayaddr.Parse(addr)
		if err != nil {
			return
		}
		key := relayCandidateKey{relay: relay, id: id}
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		out = append(out, addr)
	}

	add(last)
	for _, addr := range addrs {
		add(addr)
	}
	return out
}

// isLocalAddress reports whether addr is host:port with an IP literal host in
// one of local; host names, malformed addresses and IPv6 literals without
// brackets are not local.
func isLocalAddress(addr string, local []*net.IPNet) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	for _, network := range local {
		if network != nil && network.Contains(ip) {
			return true
		}
	}
	return false
}

// Returns min when max is below it, so the caller never busy-loops.
func backoffDelay(failures int, min, max time.Duration) time.Duration {
	if max < min || failures <= 0 {
		return min
	}
	delay := min << failures
	previous := min << (failures - 1)
	if delay <= 0 || delay < previous || delay > max {
		return max
	}
	return delay
}

// defaultLocalNets returns the non-loopback interface networks of this host.
func defaultLocalNets() ([]*net.IPNet, error) {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil, err
	}
	nets := make([]*net.IPNet, 0, len(addrs))
	for _, addr := range addrs {
		network, ok := addr.(*net.IPNet)
		if !ok || network.IP.IsLoopback() {
			continue
		}
		nets = append(nets, network)
	}
	return nets, nil
}
