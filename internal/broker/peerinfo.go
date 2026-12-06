package broker

import (
	"bytes"
	"fmt"
	"sort"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory"
	"github.com/wangzw/peers/internal/pairing"
)

func advertisedAddresses(addrs []config.AdvertisedAddr) []*localpb.AdvertisedAddress {
	out := make([]*localpb.AdvertisedAddress, 0, len(addrs))
	for _, a := range addrs {
		out = append(out, &localpb.AdvertisedAddress{Kind: a.Kind, Addr: a.Addr})
	}
	return out
}

// SourceCard candidates are skipped: they can come from a withdrawn or expired
// card.
func peerAddresses(p pairing.Peer) []*localpb.AdvertisedAddress {
	direct := make([]*localpb.AdvertisedAddress, 0, len(p.Candidates))
	relay := make([]*localpb.AdvertisedAddress, 0, len(p.Candidates))
	seenDirect := make(map[string]bool, len(p.Candidates))
	seenRelay := make(map[string]bool, len(p.Candidates))
	add := func(addr string) {
		if canonical, _, ok := directory.RecognizeRelay(addr); ok {
			if seenRelay[canonical] {
				return
			}
			seenRelay[canonical] = true
			relay = append(relay, &localpb.AdvertisedAddress{Kind: config.AdvertisedKindRelay, Addr: canonical})
			return
		}
		if addr == "" || seenDirect[addr] {
			return
		}
		seenDirect[addr] = true
		direct = append(direct, &localpb.AdvertisedAddress{Kind: config.AdvertisedKindDirect, Addr: addr})
	}
	if p.Role == pairing.RoleDialer {
		for _, c := range p.Candidates {
			if c.Source == pairing.SourceAcceptor {
				add(c.Addr)
			}
		}
	}
	return append(direct, relay...)
}

func fallbackUsable(addrs []*localpb.AdvertisedAddress, usable func(config.AdvertisedAddr) bool) bool {
	for _, a := range addrs {
		if a.Kind == config.AdvertisedKindDirect {
			return true
		}
		if usable != nil && usable(config.AdvertisedAddr{Kind: a.Kind, Addr: a.Addr}) {
			return true
		}
	}
	return false
}

func directoryUsable(addrs []config.AdvertisedAddr, usable func(config.AdvertisedAddr) bool) bool {
	if usable == nil {
		return false
	}
	for _, a := range addrs {
		if usable(a) {
			return true
		}
	}
	return false
}

func linkStateToProto(ph LinkPhase) localpb.LinkState {
	switch ph {
	case LinkDialing:
		return localpb.LinkState_LINK_STATE_DIALING
	case LinkWaiting:
		return localpb.LinkState_LINK_STATE_WAITING
	case LinkHandshaking:
		return localpb.LinkState_LINK_STATE_HANDSHAKING
	case LinkEstablished:
		return localpb.LinkState_LINK_STATE_ESTABLISHED
	case LinkBackoff:
		return localpb.LinkState_LINK_STATE_BACKOFF
	case LinkRejected:
		return localpb.LinkState_LINK_STATE_REJECTED
	default:
		return localpb.LinkState_LINK_STATE_UNSPECIFIED
	}
}

// relayFailureText returns the status detail for a peer's latest attempt through
// a relay, or the empty string when no reported attempt failed.
func relayFailureText(f RelayFailure) string {
	switch f.Reason {
	case RelayFailureWrongEndpoint:
		return fmt.Sprintf("the endpoint reached through relay %s is not the Broker the address names", f.Relay)
	case RelayFailureTargetNotRegistered:
		return fmt.Sprintf("target not registered at the relay %s", f.Relay)
	case RelayFailureRelayFull:
		return fmt.Sprintf("relay %s is full", f.Relay)
	case RelayFailureQuotaExhausted:
		text := fmt.Sprintf("relay %s refused: this relay user's traffic quota is used up", f.Relay)
		if !f.Until.IsZero() {
			text += " until " + f.Until.UTC().Format(time.RFC3339)
		}
		return text
	case RelayFailureUserLimit:
		text := fmt.Sprintf("relay %s refused: this relay user exceeded a limit", f.Relay)
		if f.Limit != "" {
			text += ": " + f.Limit
			if f.LimitValue != 0 {
				text += fmt.Sprintf(" (%d)", f.LimitValue)
			}
		}
		return text
	case RelayFailureCannotJoin:
		return fmt.Sprintf("relay %s cannot join the connection at this time", f.Relay)
	default:
		return ""
	}
}

// relayFailureWithFacts fills a used-up quota's reset time from the relay's
// latest facts when the failure itself carries none.
func relayFailureWithFacts(f RelayFailure, relays RelayStates) RelayFailure {
	if f.Reason != RelayFailureQuotaExhausted || !f.Until.IsZero() || relays == nil {
		return f
	}
	for _, s := range relays.States() {
		if s.Address == f.Relay && s.Facts != nil && s.Facts.Usage.QuotaResetsAt != nil {
			f.Until = *s.Facts.Usage.QuotaResetsAt
			break
		}
	}
	return f
}

func peerStatusDetail(st PeerLinkStatus, refused bool) string {
	var detail string
	switch st.Failure {
	case FailureNotAPeer:
		detail = "the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect"
	case FailureRoleMismatch:
		detail = "both Brokers consider themselves the dialer for this pair; pair again to fix the roles"
	case FailureVersionIncompatible:
		detail = "link protocol version incompatible with this peer; upgrade the older Broker"
	case FailureInboundLimit:
		detail = "the peer sent more state frames than this Broker's inbound limit allows on one connection; the link was closed and will reconnect after a backoff; check the audit log for the link_down record"
	}
	if detail != "" && st.Detail != "" {
		detail += ": " + st.Detail
	}
	if text := relayFailureText(st.RelayFailure); text != "" {
		if detail != "" {
			detail += "; "
		}
		detail += text
	}
	if refused {
		if detail != "" {
			detail += "; "
		}
		detail += "the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted"
	}
	return detail
}

// displayPeerAlias is the alias a peer is shown under: its reported alias, or
// its rendered fingerprint prefix when it reports none.
func displayPeerAlias(p pairing.Peer) string {
	if p.Alias != "" {
		return p.Alias
	}
	return FingerprintPrefix(p.Fingerprint)
}

// peerBrokerInfo builds a peer's entry. dirAddrs is the directory's list for
// the peer, or nil when it does not list the peer; usable is nil without a
// directory.
func peerBrokerInfo(p pairing.Peer, st PeerLinkStatus, dirAddrs []config.AdvertisedAddr, usable func(config.AdvertisedAddr) bool) *localpb.BrokerInfo {
	alias := displayPeerAlias(p)
	var addrs []*localpb.AdvertisedAddress
	var reachable bool
	if dirAddrs != nil {
		addrs = advertisedAddresses(dirAddrs)
		reachable = directoryUsable(dirAddrs, usable)
	} else {
		addrs = peerAddresses(p)
		reachable = fallbackUsable(addrs, usable)
	}

	status := localpb.BrokerStatus_BROKER_STATUS_NOT_DIRECTLY_REACHABLE
	switch {
	case st.Phase == LinkEstablished:
		status = localpb.BrokerStatus_BROKER_STATUS_CONNECTED
	case reachable:
		status = localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE
	}

	var role localpb.PeerRole
	switch p.Role {
	case pairing.RoleDialer:
		role = localpb.PeerRole_PEER_ROLE_DIALER
	case pairing.RoleAcceptor:
		role = localpb.PeerRole_PEER_ROLE_ACCEPTOR
	}

	fp := make([]byte, len(p.Fingerprint))
	copy(fp, p.Fingerprint[:])

	var linkPath localpb.LinkPath
	var relayAddress string
	if st.Phase == LinkEstablished {
		if st.Via == "" {
			linkPath = localpb.LinkPath_LINK_PATH_DIRECT
		} else {
			linkPath = localpb.LinkPath_LINK_PATH_RELAYED
			relayAddress = st.Via
		}
	}

	return &localpb.BrokerInfo{
		Alias:               alias,
		Fingerprint:         fp,
		AdvertisedAddresses: addrs,
		IsPeer:              true,
		Status:              status,
		Role:                role,
		StatusDetail:        peerStatusDetail(st, p.AddressListRefused),
		LinkState:           linkStateToProto(st.Phase),
		LinkPath:            linkPath,
		RelayAddress:        relayAddress,
	}
}

func sortBrokerInfos(infos []*localpb.BrokerInfo) {
	sort.SliceStable(infos, func(i, j int) bool {
		a, b := infos[i], infos[j]
		if a.GetIsPeer() != b.GetIsPeer() {
			return a.GetIsPeer()
		}
		if a.GetAlias() != b.GetAlias() {
			return a.GetAlias() < b.GetAlias()
		}
		return bytes.Compare(a.GetFingerprint(), b.GetFingerprint()) < 0
	})
}

// peerView reads the pairing, link and catalog surfaces; the catalog is looked
// up on every call so an assembler can install it after the view was built.
type peerView struct {
	p       PairingOps
	l       PeerLinks
	catalog func() BrokerCatalog
	relays  RelayStates
}

func (v peerView) infos() []*localpb.BrokerInfo {
	if v.p == nil || v.l == nil {
		return []*localpb.BrokerInfo{}
	}
	var catalog BrokerCatalog
	if v.catalog != nil {
		catalog = v.catalog()
	}
	peers := v.p.Peers()
	out := make([]*localpb.BrokerInfo, 0, len(peers))
	for _, peer := range peers {
		var dirAddrs []config.AdvertisedAddr
		var usable func(config.AdvertisedAddr) bool
		if catalog != nil {
			dirAddrs = catalog.CardAddresses(peer.Fingerprint)
			usable = catalog.UsableAddress
		}
		st := v.l.Status(peer.Fingerprint)
		st.RelayFailure = relayFailureWithFacts(st.RelayFailure, v.relays)
		out = append(out, peerBrokerInfo(peer, st, dirAddrs, usable))
	}
	sortBrokerInfos(out)
	return out
}
