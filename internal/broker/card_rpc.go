package broker

import (
	"context"
	"errors"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// cardSource is what the ExportCard and AddPeer handlers need beyond the identity,
// PairingOps, the configuration and the audit writer.
type cardSource struct {
	// Addresses is the advertised address list the exported card carries,
	// relay items included, in card order.
	Addresses func() []config.AdvertisedAddr
	// Usable reports whether this side can dial a: a direct item, or a relay item
	// for whose relay config.HasRelayKey reports a relay entry.
	Usable func(a config.AdvertisedAddr) bool
	// Links drops a replaced peer's link and tracks the added peer; nil where
	// there is no link, and then AddPeer closes and tracks nothing.
	Links cardLinks
}

type cardLinks interface {
	Drop(fp pairing.Fingerprint)
	Track(fp pairing.Fingerprint)
}

// cardSource returns the running Broker's card handler seam: its advertised
// addresses, its directory's usability test and its link.
func (b *Broker) cardSource() cardSource {
	return cardSource{
		Addresses: b.deps.Config.Advertised,
		Usable:    b.cardUsableAddress,
		Links:     b.deps.PeerLinks,
	}
}

func (b *Broker) cardUsableAddress(a config.AdvertisedAddr) bool {
	if b.deps.Catalog == nil {
		return false
	}
	return b.deps.Catalog.UsableAddress(a)
}

// ExportCard returns this Broker's broker card, signed from its identity, its
// current alias and its advertised address list, relay items included, together
// with the fingerprint, alias and addresses the card carries. A local-only
// degraded Broker returns broker_degraded, and a Broker without an identity or
// with no clock returns internal.
func (b *Broker) ExportCard(_ context.Context, _ *localpb.ExportCardRequest) (*localpb.ExportCardResponse, error) {
	return b.exportCard(b.cardSource())
}

// exportCard is the ExportCard handler over the card handler seam source.
func (b *Broker) exportCard(src cardSource) (*localpb.ExportCardResponse, error) {
	if degraded := b.degradedState(); degraded != nil &&
		degraded.Level == localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY {
		msg := degraded.Reason
		if degraded.Fix != "" {
			msg += "; " + degraded.Fix
		}
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED, "%s", msg))
	}
	if b.deps.DirectoryIdentity == nil || b.deps.Clock == nil {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL,
			"peer management is not available in this Broker"))
	}

	var addrs []config.AdvertisedAddr
	if src.Addresses != nil {
		addrs = src.Addresses()
	}
	addrs = directory.CardAddrsWithinCaps(addrs)
	alias := b.effectiveAlias()
	card, err := directory.ExportCard(b.deps.DirectoryIdentity, alias, addrs, b.deps.Clock.Now())
	if err != nil {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL,
			"exporting the broker card failed: %v", err))
	}
	resp := &localpb.ExportCardResponse{
		Card:        card,
		Fingerprint: b.deps.DirectoryIdentity.Fingerprint().String(),
		Alias:       alias,
		Addresses:   make([]*localpb.AdvertisedAddress, 0, len(addrs)),
	}
	for _, a := range addrs {
		resp.Addresses = append(resp.Addresses, &localpb.AdvertisedAddress{Kind: a.Kind, Addr: a.Addr})
	}
	return resp, nil
}

// AddPeer parses a broker card and adds its Broker as a peer with this side's
// role, replacing an entry with the same fingerprint. On a running Broker a
// replaced peer's link is dropped and the link tracks the added peer. A
// malformed or unverifiable card, an unspecified role and this Broker's own
// card are refused with invalid_argument; a local-only degraded Broker returns
// broker_degraded.
func (b *Broker) AddPeer(ctx context.Context, req *localpb.AddPeerRequest) (*localpb.AddPeerResponse, error) {
	return b.addPeer(ctx, req, b.cardSource())
}

// addPeer is the AddPeer handler over the card handler seam source.
func (b *Broker) addPeer(ctx context.Context, req *localpb.AddPeerRequest, src cardSource) (*localpb.AddPeerResponse, error) {
	if degraded := b.degradedState(); degraded != nil &&
		degraded.Level == localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY {
		msg := degraded.Reason
		if degraded.Fix != "" {
			msg += "; " + degraded.Fix
		}
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED, "%s", msg))
	}
	actor, err := b.auditActor(ctx, req.GetAgentId())
	if err != nil {
		return nil, toStatus(err)
	}
	role, ok := protoPeerRole(req.GetRole())
	if !ok {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			"role must be dialer or acceptor"))
	}
	card, err := directory.ParseCard(req.GetCard())
	if err != nil {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", err))
	}
	if b.deps.Pairing == nil {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL,
			"peer management is not available in this Broker"))
	}

	replaced, err := b.deps.Pairing.AddFromCard(card, role)
	if err != nil {
		return nil, toStatus(addPeerError(err))
	}

	committed := pairing.Peer{
		Fingerprint: card.Fingerprint,
		PublicKey:   append([]byte(nil), card.PublicKey...),
		Alias:       card.Alias,
		Role:        role,
		FromCard:    role == pairing.RoleDialer,
	}
	if stored, ok := b.deps.Pairing.Peer(card.Fingerprint); ok {
		committed = stored
	}
	if b.deps.Reachability != nil {
		b.deps.Reachability.PairingCommitted(committed)
	}
	if src.Links != nil {
		if replaced {
			src.Links.Drop(card.Fingerprint)
		}
		src.Links.Track(card.Fingerprint)
	}
	b.deps.Config.Audit(peerAddedEvent(actor, card.Fingerprint, card.Alias, role))

	usable, relays := cardUsability(card.Addresses, src.Usable)
	return &localpb.AddPeerResponse{
		Fingerprint:        card.Fingerprint.String(),
		Alias:              card.Alias,
		Role:               req.GetRole(),
		Replaced:           replaced,
		Usable:             usable,
		RelaysWithoutEntry: relays,
	}, nil
}

func protoPeerRole(role localpb.PeerRole) (pairing.Role, bool) {
	switch role {
	case localpb.PeerRole_PEER_ROLE_DIALER:
		return pairing.RoleDialer, true
	case localpb.PeerRole_PEER_ROLE_ACCEPTOR:
		return pairing.RoleAcceptor, true
	default:
		return pairing.RoleUnknown, false
	}
}

func addPeerError(err error) *Error {
	if errors.Is(err, pairing.ErrStore) || errors.Is(err, pairing.ErrNotOpen) {
		return Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL, "adding the peer failed: %v", err)
	}
	return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", err)
}

// cardUsability reports whether some card address passes usable and names each
// relay of the card's relay items that fails usable, in card order and without
// duplicates, as the relay's canonical host:port.
func cardUsability(addrs []config.AdvertisedAddr, usable func(config.AdvertisedAddr) bool) (bool, []string) {
	okAny := false
	var relays []string
	seen := make(map[string]bool)
	for _, a := range addrs {
		if usable != nil && usable(a) {
			okAny = true
			continue
		}
		if a.Kind != config.AdvertisedKindRelay {
			continue
		}
		_, relay, recognized := directory.RecognizeRelay(a.Addr)
		if !recognized || seen[relay] {
			continue
		}
		seen[relay] = true
		relays = append(relays, relay)
	}
	return okAny, relays
}
