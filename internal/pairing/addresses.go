package pairing

import (
	"log/slog"
	"net"
	"strconv"
	"strings"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// maxAdvertisedAddrLen bounds one stored candidate address: a 253-byte domain
// name, ':' and a five-digit port, measured without a fully qualified name's
// trailing dot.
const maxAdvertisedAddrLen = 259

// filterKnown keeps the recordable items of a list: a non-empty direct item and
// a relay item relayaddr.Parse accepts, the relay stored in its canonical form.
// Items of another kind and malformed items are skipped without logging, since a
// hostile peer could repeat one to grow the log.
func filterKnown(addrs []config.AdvertisedAddr) []config.AdvertisedAddr {
	out := make([]config.AdvertisedAddr, 0, len(addrs))
	for _, a := range addrs {
		switch a.Kind {
		case config.AdvertisedKindDirect:
			if a.Addr == "" {
				continue
			}
			out = append(out, config.AdvertisedAddr{Kind: a.Kind, Addr: a.Addr})
		case config.AdvertisedKindRelay:
			canonical, ok := canonicalRelayAddr(a.Addr)
			if !ok {
				continue
			}
			out = append(out, config.AdvertisedAddr{Kind: a.Kind, Addr: canonical})
		}
	}
	return out
}

// canonicalRelayAddr returns the canonical spelling of a relay address that
// relayaddr.Parse accepts.
func canonicalRelayAddr(addr string) (string, bool) {
	relay, id, err := relayaddr.Parse(addr)
	if err != nil {
		return "", false
	}
	return relayaddr.Format(relay, id), true
}

// overAdvertisedCaps reports whether a received list holds more than the direct
// cap or more than the relay cap. Each kind is counted as received, before any
// item is validated; an unrecognized kind is not counted.
func overAdvertisedCaps(addrs []config.AdvertisedAddr) bool {
	direct, relay := 0, 0
	for _, a := range addrs {
		switch a.Kind {
		case config.AdvertisedKindDirect:
			direct++
		case config.AdvertisedKindRelay:
			relay++
		}
	}
	return direct > config.MaxDirectAdvertised || relay > config.MaxRelayAdvertised
}

// adoptKnown keeps the recordable items of a list and never caps it. A malformed
// entry is not logged: a hostile peer could repeat one to grow the log.
func adoptKnown(addrs []config.AdvertisedAddr) []config.AdvertisedAddr {
	out := make([]config.AdvertisedAddr, 0, len(addrs))
	for _, a := range filterKnown(addrs) {
		if a.Kind == config.AdvertisedKindDirect && !validAdvertisedAddr(a.Addr) {
			continue
		}
		out = append(out, a)
	}
	return out
}

func validDialPort(port string) bool {
	if port == "" {
		return false
	}
	for i := 0; i < len(port); i++ {
		if port[i] < '0' || port[i] > '9' {
			return false
		}
	}
	number, err := strconv.Atoi(port)
	return err == nil && number >= 1 && number <= 65535
}

func validAdvertisedAddr(addr string) bool {
	// Reject an address far past the bound before splitting it; the precise
	// check gives a trailing dot one byte of slack.
	if addr == "" || len(addr) > maxAdvertisedAddrLen+1 {
		return false
	}
	if strings.ContainsAny(addr, "()") {
		return false
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" || !validDialPort(port) || !config.ValidDialHost(host) {
		return false
	}
	// config.ValidDialHost strips one trailing dot before applying the 253-byte
	// limit, so measure without it or a boundary address configuration accepts
	// is dropped.
	stored := len(addr)
	if strings.HasSuffix(host, ".") {
		stored--
	}
	return stored <= maxAdvertisedAddrLen
}

// mergeCandidateList returns the candidates of an entry in dial order. The
// direct addresses come first, merged and deduplicated by canonical form in the
// order observed peer, observed card, recorded, pairing, followed by the relay
// addresses merged and deduplicated by canonical relay address in the same
// source order. An acceptor has no pairing source.
func mergeCandidateList(e *peerEntry) []Candidate {
	if e == nil || (e.rel.role != RoleDialer && e.rel.role != RoleAcceptor) {
		return nil
	}

	var direct, relay []Candidate
	seenDirect := make(map[string]struct{})
	seenRelay := make(map[string]struct{})

	appendDirect := func(addr string, source AddressSource) {
		if addr == "" {
			return
		}
		key := CanonicalAddress(addr)
		if _, dup := seenDirect[key]; dup {
			return
		}
		seenDirect[key] = struct{}{}
		direct = append(direct, Candidate{Source: source, Addr: addr})
	}
	appendRelay := func(addr string, source AddressSource) {
		relayHost, id, err := relayaddr.Parse(addr)
		if err != nil {
			return
		}
		canonical := relayaddr.Format(relayHost, id)
		if _, dup := seenRelay[canonical]; dup {
			return
		}
		seenRelay[canonical] = struct{}{}
		relay = append(relay, Candidate{Source: source, Addr: canonical})
	}
	appendDirectList := func(addrs []config.AdvertisedAddr, source AddressSource) {
		for _, a := range addrs {
			if a.Kind == config.AdvertisedKindDirect {
				appendDirect(a.Addr, source)
			}
		}
	}
	appendRelayList := func(addrs []config.AdvertisedAddr, source AddressSource) {
		for _, a := range addrs {
			if a.Kind == config.AdvertisedKindRelay {
				appendRelay(a.Addr, source)
			}
		}
	}

	sources := []struct {
		addrs  []config.AdvertisedAddr
		source AddressSource
	}{
		{e.obs.peer, SourcePeer},
		{e.obs.card, SourceCard},
		{e.rel.recorded, SourceRecorded},
	}
	for _, s := range sources {
		appendDirectList(s.addrs, s.source)
	}
	pairingIsRelay := e.rel.role == RoleDialer &&
		len(e.rel.pairingAddr) >= len(relayaddr.Scheme) &&
		strings.EqualFold(e.rel.pairingAddr[:len(relayaddr.Scheme)], relayaddr.Scheme)
	if e.rel.role == RoleDialer && !pairingIsRelay {
		appendDirect(e.rel.pairingAddr, SourcePairing)
	}
	for _, s := range sources {
		appendRelayList(s.addrs, s.source)
	}
	if e.rel.role == RoleDialer && pairingIsRelay {
		appendRelay(e.rel.pairingAddr, SourcePairing)
	}
	return append(direct, relay...)
}

// relationshipAddresses returns the addresses whose canonical form matches an
// address of the recorded source or, for a dialer, the pairing source, in the
// spelling addrs carries after deduplication.
func relationshipAddresses(e *peerEntry, addrs []string) []string {
	if e == nil {
		return nil
	}
	directKeys := make(map[string]struct{})
	relayKeys := make(map[string]struct{})
	addSource := func(kind, addr string) {
		switch kind {
		case config.AdvertisedKindDirect:
			if addr != "" {
				directKeys[CanonicalAddress(addr)] = struct{}{}
			}
		case config.AdvertisedKindRelay:
			if canonical, ok := canonicalRelayAddr(addr); ok {
				relayKeys[canonical] = struct{}{}
			}
		}
	}
	for _, a := range e.rel.recorded {
		addSource(a.Kind, a.Addr)
	}
	if e.rel.role == RoleDialer && e.rel.pairingAddr != "" {
		if isRelayAddress(e.rel.pairingAddr) {
			addSource(config.AdvertisedKindRelay, e.rel.pairingAddr)
		} else {
			addSource(config.AdvertisedKindDirect, e.rel.pairingAddr)
		}
	}
	if len(directKeys) == 0 && len(relayKeys) == 0 {
		return nil
	}
	var out []string
	for _, addr := range addrs {
		if isRelayAddress(addr) {
			canonical, ok := canonicalRelayAddr(addr)
			if !ok {
				continue
			}
			if _, ok := relayKeys[canonical]; ok {
				out = append(out, addr)
			}
			continue
		}
		if _, ok := directKeys[CanonicalAddress(addr)]; ok {
			out = append(out, addr)
		}
	}
	return out
}

// The last connected address is returned even when no candidate source is
// populated, so link can still redial the address that last worked.
func mergeCandidates(e *peerEntry) (addresses, relationship []string, last string) {
	if e == nil || (e.rel.role != RoleDialer && e.rel.role != RoleAcceptor) {
		return nil, nil, ""
	}
	last = e.obs.lastConnected
	list := mergeCandidateList(e)
	if len(list) == 0 {
		return nil, nil, last
	}
	addresses = make([]string, 0, len(list))
	for _, c := range list {
		addresses = append(addresses, c.Addr)
	}
	relationship = relationshipAddresses(e, addresses)
	return addresses, relationship, last
}

// ObservePeerAddresses adopts the list as the observed peer list of a peer,
// whichever this side's role, with the list the peer last told in Hello or
// PeerInfo, or refuses it whole when it holds more than a cap:
// the previous list stays, the peer's refusal mark is set and an
// address_list_refused event is written. Calls for unknown peers are ignored; a
// persistence failure keeps the new value in memory and is logged.
func (p *Pairing) ObservePeerAddresses(fp Fingerprint, addresses []config.AdvertisedAddr) {
	if p == nil || p.peers == nil {
		slog.Error("pairing: ObservePeerAddresses on an unopened instance", "fingerprint", fingerprintHex(fp))
		return
	}
	obsErr := p.prepareObservedWrite()
	refused, alias, err := p.peers.updateSourceWith(fp, SourcePeer, addresses, obsErr)
	if err != nil {
		slog.Error("pairing: persist peer addresses", "fingerprint", fingerprintHex(fp), "error", err)
		return
	}
	if refused && p.settings != nil {
		auditAddressListRefused(p.settings, p.now(), fp, alias)
	}
}

// UpdateCardAddresses replaces the directory-card-sourced observed list of a
// peer, whichever this side's role. The list is neither counted nor capped.
// Calls for unknown peers are ignored; a persistence failure keeps the new
// value in memory and is logged.
func (p *Pairing) UpdateCardAddresses(fp Fingerprint, addresses []config.AdvertisedAddr) {
	if p == nil || p.peers == nil {
		slog.Error("pairing: UpdateCardAddresses on an unopened instance", "fingerprint", fingerprintHex(fp))
		return
	}
	obsErr := p.prepareObservedWrite()
	if _, _, err := p.peers.updateSourceWith(fp, SourceCard, addresses, obsErr); err != nil {
		slog.Error("pairing: persist card addresses", "fingerprint", fingerprintHex(fp), "error", err)
	}
}

// Candidates returns the candidate addresses of fp in dial order, direct then
// relay, for every peer whichever this side's role; relationship holds those of
// addresses that come from the recorded or pairing source, in the same spelling
// as in addresses; last is the address over which this side last opened a link
// with fp, empty when none is recorded.
func (p *Pairing) Candidates(fp Fingerprint) (addresses []string, relationship []string, last string) {
	if p == nil || p.peers == nil {
		return nil, nil, ""
	}
	entry, ok := p.peers.get(fp)
	if !ok {
		return nil, nil, ""
	}
	return mergeCandidates(&entry)
}
