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

func mergeCandidateList(e *peerEntry) []Candidate {
	if e == nil || e.role != RoleDialer {
		return nil
	}

	var direct, relay []Candidate
	seenDirect := make(map[string]struct{})
	seenRelay := make(map[string]struct{})

	appendDirect := func(addr string, source AddressSource) {
		if addr == "" {
			return
		}
		if _, dup := seenDirect[addr]; dup {
			return
		}
		seenDirect[addr] = struct{}{}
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

	for _, a := range e.acceptor {
		if a.Kind == config.AdvertisedKindDirect {
			appendDirect(a.Addr, SourceAcceptor)
		}
	}
	for _, a := range e.card {
		if a.Kind == config.AdvertisedKindDirect {
			appendDirect(a.Addr, SourceCard)
		}
	}
	pairingIsRelay := len(e.pairingAddr) >= len(relayaddr.Scheme) &&
		strings.EqualFold(e.pairingAddr[:len(relayaddr.Scheme)], relayaddr.Scheme)
	if !pairingIsRelay {
		appendDirect(e.pairingAddr, SourcePairing)
	}

	for _, a := range e.acceptor {
		if a.Kind == config.AdvertisedKindRelay {
			appendRelay(a.Addr, SourceAcceptor)
		}
	}
	for _, a := range e.card {
		if a.Kind == config.AdvertisedKindRelay {
			appendRelay(a.Addr, SourceCard)
		}
	}
	if pairingIsRelay {
		appendRelay(e.pairingAddr, SourcePairing)
	}

	return append(direct, relay...)
}

// The last connected address is returned even when no candidate source is
// populated, so link can still redial the address that last worked.
func mergeCandidates(e *peerEntry) ([]string, string) {
	if e == nil || e.role != RoleDialer {
		return nil, ""
	}
	list := mergeCandidateList(e)
	if len(list) == 0 {
		return nil, e.lastConnected
	}
	addrs := make([]string, 0, len(list))
	for _, c := range list {
		addrs = append(addrs, c.Addr)
	}
	return addrs, e.lastConnected
}

// ObserveAcceptorAddresses adopts the acceptor-sourced candidate list of a dialer
// peer, or refuses it whole when it holds more than a cap: the previous list
// stays, the peer's refusal mark is set and an address_list_refused event is
// written. Calls for unknown or acceptor peers are ignored; a persistence failure
// keeps the old list and is logged.
func (p *Pairing) ObserveAcceptorAddresses(fp Fingerprint, addresses []config.AdvertisedAddr) {
	if p == nil || p.peers == nil {
		slog.Error("pairing: ObserveAcceptorAddresses on an unopened instance", "fingerprint", fingerprintHex(fp))
		return
	}
	refused, alias, err := p.peers.updateSource(fp, SourceAcceptor, addresses)
	if err != nil {
		slog.Error("pairing: persist acceptor addresses", "fingerprint", fingerprintHex(fp), "error", err)
		return
	}
	if refused && p.settings != nil {
		auditAddressListRefused(p.settings, p.now(), fp, alias)
	}
}

// UpdateCardAddresses replaces the directory-card-sourced candidate list of a
// dialer peer. The list is neither counted nor capped. Calls for unknown or
// acceptor peers are ignored; a persistence failure keeps the old list and is
// logged.
func (p *Pairing) UpdateCardAddresses(fp Fingerprint, addresses []config.AdvertisedAddr) {
	if p == nil || p.peers == nil {
		slog.Error("pairing: UpdateCardAddresses on an unopened instance", "fingerprint", fingerprintHex(fp))
		return
	}
	if _, _, err := p.peers.updateSource(fp, SourceCard, addresses); err != nil {
		slog.Error("pairing: persist card addresses", "fingerprint", fingerprintHex(fp), "error", err)
	}
}

// Candidates returns the candidate addresses of a dialer peer in dial order and
// the last connected address. Acceptor peers and unknown fingerprints have no
// candidates.
func (p *Pairing) Candidates(fp Fingerprint) (addresses []string, last string) {
	if p == nil || p.peers == nil {
		return nil, ""
	}
	entry, ok := p.peers.get(fp)
	if !ok {
		return nil, ""
	}
	return mergeCandidates(&entry)
}
