package broker

import (
	"bytes"
	"fmt"
	"sort"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

func advertisedAddresses(addrs []config.AdvertisedAddr) []*localpb.AdvertisedAddress {
	out := make([]*localpb.AdvertisedAddress, 0, len(addrs))
	for _, a := range addrs {
		out = append(out, &localpb.AdvertisedAddress{Kind: a.Kind, Addr: a.Addr})
	}
	return out
}

// peerAddresses builds the fallback advertised address list when the directory
// does not list the peer: the observed peer list when this side holds one,
// whichever this side's role, and otherwise the recorded list (the list the
// other side told at pairing or the card the peer was added from). Direct
// items come first, then relay items in canonical spelling; SourceCard and
// SourcePairing candidates are not part of the fallback. The recorded list is
// taken from Peer.Recorded, so a recorded address also present in another
// source is not hidden by deduplication.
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
	observed := false
	for _, c := range p.Candidates {
		if c.Source == pairing.SourcePeer {
			observed = true
			add(c.Addr)
		}
	}
	if observed {
		return append(direct, relay...)
	}
	for _, addr := range p.Recorded {
		add(addr)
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
	case LinkStopped:
		return localpb.LinkState_LINK_STATE_STOPPED
	default:
		return localpb.LinkState_LINK_STATE_UNSPECIFIED
	}
}

// relayFailureText returns the status detail for a peer's latest attempt through
// a relay, or the empty string when no reported attempt failed.
func relayFailureText(f RelayFailure) string {
	relay := relayaddr.Display(f.Relay)
	switch f.Reason {
	case RelayFailureWrongEndpoint:
		return fmt.Sprintf("the endpoint reached through relay %s is not the Broker the address names", relay)
	case RelayFailureTargetNotRegistered:
		return fmt.Sprintf("target not registered at the relay %s", relay)
	case RelayFailureRelayFull:
		return fmt.Sprintf("relay %s is full", relay)
	case RelayFailureQuotaExhausted:
		text := fmt.Sprintf("relay %s refused: this relay user's traffic quota is used up", relay)
		if !f.Until.IsZero() {
			text += " until " + f.Until.UTC().Format(time.RFC3339)
		}
		return text
	case RelayFailureUserLimit:
		text := fmt.Sprintf("relay %s refused: this relay user exceeded a limit", relay)
		if f.Limit != "" {
			text += ": " + f.Limit
			if f.LimitValue != 0 {
				text += fmt.Sprintf(" (%d)", f.LimitValue)
			}
		}
		return text
	case RelayFailureCannotJoin:
		return fmt.Sprintf("relay %s cannot join the connection at this time", relay)
	default:
		return ""
	}
}

// addressListRefusedDetail is the detail of a peer whose latest advertised
// address list was refused.
const addressListRefusedDetail = "the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted"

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

// relayFailureBeforeFacts returns f with the reset time cleared, the text of the
// peer's relay failure without its reset time.
func relayFailureBeforeFacts(f RelayFailure) RelayFailure {
	f.Until = time.Time{}
	return f
}

// relayWaitText returns the text stating that the dialer waits before its next
// attempt through the relay, or the empty string when no wait runs at now.
func relayWaitText(f RelayFailure, now time.Time) string {
	if f.DialWaitUntil.IsZero() || !now.Before(f.DialWaitUntil) {
		return ""
	}
	switch f.Reason {
	case RelayFailureUserLimit, RelayFailureQuotaExhausted:
	default:
		return ""
	}
	const tail = " as the relay asked"
	until := f.DialWaitUntil.UTC().Format(time.RFC3339)
	if f.Reason == RelayFailureQuotaExhausted && !f.Until.IsZero() &&
		f.Until.UTC().Format(time.RFC3339) == until {
		return "dials through this relay wait until then" + tail
	}
	return "dials through this relay wait until " + until + tail
}

// stoppedDetail carries the values the stopped-redialing status text names:
// the peer's name for the command and the current link.redial_for value.
type stoppedDetail struct {
	broker    string
	redialFor time.Duration
}

// stoppedRedialingText returns the status detail of a dialer that stopped
// redialing after its redial window ended without a link.
func stoppedRedialingText(broker string, redialFor time.Duration) string {
	if redialFor <= 0 {
		redialFor = 10 * time.Minute
	}
	return fmt.Sprintf("this Broker stopped redialing after link.redial_for (%s) without a link; it reconnects when the peer connects, or run peers broker connect %s", redialFor, broker)
}

// stoppedSendSuffix returns the send error suffix of a stopped dialer.
func stoppedSendSuffix(broker string) string {
	return "; this Broker stopped redialing; run peers broker connect " + broker
}

// unpairedNotAPeerDetail is the detail of a peer that was unpaired on the other
// side.
const unpairedNotAPeerDetail = "the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect"

// notHeldDetail returns the status detail and failure text of a peer added from
// its card, on which this side is the dialer, that does not hold this Broker as
// its peer. The text starts with p's display alias and names p in the command
// remedy as peerNameForCommand renders it from p and the other peers.
func notHeldDetail(p pairing.Peer, peers []pairing.Peer) string {
	return displayPeerAlias(p) + " does not hold this Broker as its peer: it has not added this Broker's card, or it removed it; redialing has stopped; after it adds this Broker's card with --role acceptor, add its card here again or run peers broker connect " + peerNameForCommand(p, peers)
}

// peerStatusTexts returns the detail texts of a peer's link status, in the order
// the detail lists them: the failure, the stopped-redialing text, the version
// and inbound-limit texts, the relay failure, then the refused address list.
// wait, when not empty, directly follows the relay failure text.
// notHeld, when not empty, is the text of a peer added from its card rejected as
// not a peer, in place of the unpaired text. stopped, when given, supplies the
// stopped text's peer name and redial_for value.
func peerStatusTexts(st PeerLinkStatus, refused bool, wait, notHeld string, stopped ...stoppedDetail) []string {
	var texts []string
	switch st.Failure {
	case FailureNotAPeer:
		detail := unpairedNotAPeerDetail
		if notHeld != "" {
			detail = notHeld
		}
		if st.Detail != "" {
			detail += ": " + st.Detail
		}
		texts = append(texts, detail)
	case FailureRoleMismatch:
		detail := "both Brokers consider themselves the dialer for this pair; pair again to fix the roles"
		if st.Detail != "" {
			detail += ": " + st.Detail
		}
		texts = append(texts, detail)
	case FailureBothAcceptors:
		detail := "both Brokers consider themselves the acceptor for this pair; pair again to fix the roles"
		if st.Detail != "" {
			detail += ": " + st.Detail
		}
		texts = append(texts, detail)
	}
	if st.Phase == LinkStopped {
		opt := stoppedDetail{}
		if len(stopped) > 0 {
			opt = stopped[0]
		}
		texts = append(texts, stoppedRedialingText(opt.broker, opt.redialFor))
	}
	var detail string
	switch st.Failure {
	case FailureVersionIncompatible:
		detail = "link protocol version incompatible with this peer; upgrade the older Broker"
	case FailureInboundLimit:
		detail = "the peer sent more state frames than this Broker's inbound limit allows on one connection; the link was closed and will reconnect after a backoff; check the audit log for the link_down record"
	}
	if detail != "" && st.Detail != "" {
		detail += ": " + st.Detail
	}
	if detail != "" {
		texts = append(texts, detail)
	}
	if text := relayFailureText(st.RelayFailure); text != "" {
		texts = append(texts, text)
		if wait != "" {
			texts = append(texts, wait)
		}
	}
	if refused {
		texts = append(texts, addressListRefusedDetail)
	}
	return texts
}

func peerStatusDetail(st PeerLinkStatus, refused bool) string {
	return peerStatusDetailFor(st, refused, "")
}

// peerStatusDetailFor is peerStatusDetail with notHeld, the text of a peer added
// from its card rejected as not a peer, or empty.
func peerStatusDetailFor(st PeerLinkStatus, refused bool, notHeld string) string {
	return strings.Join(peerStatusTexts(st, refused, "", notHeld), "; ")
}

// peerStatusDetailWithReachability composes the detail ListBrokers and the
// Connect reply give a peer. For a reconnecting or unreachable peer with a
// reason, the reason comes first, and a text equal to it is not repeated. When
// the reason is the text of the peer's relay failure without its reset time,
// the filled text stands in the reason's place and is not repeated; the wait
// text directly follows it, as it does the failure text.
func peerStatusDetailWithReachability(st PeerLinkStatus, refused bool, rec Reachability, ok bool, now time.Time, stopped ...stoppedDetail) string {
	return peerStatusDetailWithReachabilityFor(st, refused, "", rec, ok, now, stopped...)
}

// peerStatusDetailWithReachabilityFor is peerStatusDetailWithReachability with
// notHeld, the not-held text of a peer added from its card, or empty.
func peerStatusDetailWithReachabilityFor(st PeerLinkStatus, refused bool, notHeld string, rec Reachability, ok bool, now time.Time, stopped ...stoppedDetail) string {
	wait := relayWaitText(st.RelayFailure, now)
	texts := peerStatusTexts(st, refused, wait, notHeld, stopped...)
	if !ok || rec.State == ReachConnected || rec.Reason == "" {
		return strings.Join(texts, "; ")
	}
	reason := rec.Reason
	if reason == relayFailureText(relayFailureBeforeFacts(st.RelayFailure)) {
		reason = relayFailureText(st.RelayFailure)
	}
	relayText := relayFailureText(st.RelayFailure)
	relayDropped := relayText != "" && relayText == reason
	out := make([]string, 0, len(texts)+1)
	out = append(out, reason)
	if relayDropped && wait != "" {
		out = append(out, wait)
	}
	for _, text := range texts {
		if text == reason || (relayDropped && text == wait) {
			continue
		}
		out = append(out, text)
	}
	return strings.Join(out, "; ")
}

// reachStateToProto maps a reachability state to the local interface's value.
func reachStateToProto(state ReachState) localpb.PeerReachability {
	switch state {
	case ReachConnected:
		return localpb.PeerReachability_PEER_REACHABILITY_CONNECTED
	case ReachReconnecting:
		return localpb.PeerReachability_PEER_REACHABILITY_RECONNECTING
	case ReachUnreachable:
		return localpb.PeerReachability_PEER_REACHABILITY_UNREACHABLE
	default:
		return localpb.PeerReachability_PEER_REACHABILITY_UNSPECIFIED
	}
}

// displayPeerAlias is the alias a peer is shown under: its reported alias, or
// its rendered fingerprint prefix when it reports none.
func displayPeerAlias(p pairing.Peer) string {
	if p.Alias != "" {
		return p.Alias
	}
	return FingerprintPrefix(p.Fingerprint)
}

// peerNameForCommand returns the name command texts use for peer: its alias
// when no other peer reports that alias, otherwise its 12-digit fingerprint
// prefix.
func peerNameForCommand(p pairing.Peer, peers []pairing.Peer) string {
	name := displayPeerAlias(p)
	if p.Alias == "" {
		return name
	}
	for _, other := range peers {
		if other.Fingerprint != p.Fingerprint && other.Alias == p.Alias {
			return FingerprintPrefix(p.Fingerprint)
		}
	}
	return name
}

// peerBrokerInfoWithPeers builds a peer's entry. peers is the peer-table list
// that names the command remedy in a card-added peer's not-held text. dirAddrs
// is the directory's list for the peer, or nil when it does not list the peer;
// usable is nil without a directory. rec is the peer's reachability record,
// and reachOK is false when there is none. now is the Broker's clock reading
// that decides whether a relay dial wait is shown.
func peerBrokerInfoWithPeers(p pairing.Peer, peers []pairing.Peer, st PeerLinkStatus, dirAddrs []config.AdvertisedAddr, usable func(config.AdvertisedAddr) bool, rec Reachability, reachOK bool, now time.Time, stopped ...stoppedDetail) *localpb.BrokerInfo {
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

	role := peerRoleProto(p.Role)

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

	notHeld := ""
	if p.FromCard {
		notHeld = notHeldDetail(p, peers)
	}
	info := &localpb.BrokerInfo{
		Alias:               alias,
		Fingerprint:         fp,
		AdvertisedAddresses: addrs,
		IsPeer:              true,
		Status:              status,
		Role:                role,
		StatusDetail:        peerStatusDetailWithReachabilityFor(st, p.AddressListRefused, notHeld, rec, reachOK, now, stopped...),
		LinkState:           linkStateToProto(st.Phase),
		LinkPath:            linkPath,
		RelayAddress:        relayAddress,
		Ephemeral:           p.Ephemeral,
	}
	if reachOK {
		info.Reachability = reachStateToProto(rec.State)
		switch info.Reachability {
		case localpb.PeerReachability_PEER_REACHABILITY_RECONNECTING, localpb.PeerReachability_PEER_REACHABILITY_UNREACHABLE:
			info.ReachabilitySince = timestamppb.New(rec.Since)
		}
	}
	return info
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
	reach   peerReachability
	catalog func() BrokerCatalog
	relays  RelayStates
	clock   Clock
	// redialFor returns link.redial_for, read when the status detail is built;
	// nil keeps the default of 10m.
	redialFor func() time.Duration
}

func (v peerView) infos() []*localpb.BrokerInfo {
	if v.p == nil || v.l == nil {
		return []*localpb.BrokerInfo{}
	}
	clock := v.clock
	if clock == nil {
		clock = SystemClock()
	}
	now := clock.Now()
	var catalog BrokerCatalog
	if v.catalog != nil {
		catalog = v.catalog()
	}
	peers := v.p.Peers()
	redialFor := 10 * time.Minute
	if v.redialFor != nil {
		redialFor = v.redialFor()
	}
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
		var rec Reachability
		var reachOK bool
		if v.reach != nil {
			rec, reachOK = v.reach.Reachability(peer.Fingerprint)
		}
		stopped := stoppedDetail{broker: peerNameForCommand(peer, peers), redialFor: redialFor}
		out = append(out, peerBrokerInfoWithPeers(peer, peers, st, dirAddrs, usable, rec, reachOK, now, stopped))
	}
	sortBrokerInfos(out)
	return out
}
