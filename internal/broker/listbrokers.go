package broker

import (
	"bytes"
	"context"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

func (b *Broker) peerInfos() []*localpb.BrokerInfo {
	var reach peerReachability
	if b.deps.Reachability != nil {
		reach = b.deps.Reachability
	}
	settings := configSettings{cfg: b.deps.Config, log: b.deps.Logger}
	return peerView{
		p:         b.deps.Pairing,
		l:         b.deps.PeerLinks,
		reach:     reach,
		catalog:   func() BrokerCatalog { return b.deps.Catalog },
		relays:    b.deps.Relays,
		clock:     b.deps.Clock,
		redialFor: settings.RedialFor,
	}.infos()
}

// ListBrokers returns every Broker this Broker knows: its peers and the
// non-peers the directory holds a card for. It needs no agent identity and no
// permission check.
func (b *Broker) ListBrokers(_ context.Context, _ *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
	out := b.peerInfos()
	if b.deps.Catalog != nil {
		for _, info := range b.deps.Catalog.NonPeers() {
			if info == nil || b.knownPeer(info.GetFingerprint(), out) {
				continue
			}
			// Clone before clearing the peer-only fields: the catalog keeps the
			// entry it handed out.
			entry := proto.Clone(info).(*localpb.BrokerInfo)
			entry.IsPeer = false
			entry.Role = localpb.PeerRole_PEER_ROLE_UNSPECIFIED
			entry.LinkState = localpb.LinkState_LINK_STATE_UNSPECIFIED
			entry.LinkPath = localpb.LinkPath_LINK_PATH_UNSPECIFIED
			entry.RelayAddress = ""
			entry.Reachability = localpb.PeerReachability_PEER_REACHABILITY_UNSPECIFIED
			entry.ReachabilitySince = nil
			entry.Ephemeral = false
			out = append(out, entry)
		}
	}
	sortBrokerInfos(out)
	return &localpb.ListBrokersResponse{
		Brokers: out,
		Relays:  b.configuredRelaySummaries(),
		Local: &localpb.LocalBrokerState{
			Degraded: b.degradedState(),
			Offline:  b.offline(),
		},
	}, nil
}

// directoryListBrokers returns the peers of a persistence directory as the
// directory service's ListBrokers reports them. No Broker runs on the directory,
// so link state and reachability stay unspecified, every peer uses the fallback
// address list peerAddresses chooses when the directory does not list a peer,
// and no relays or non-peers are included. A relay item is usable when cfg has
// an entry at its relay, and a direct item is always usable.
func directoryListBrokers(p PairingOps, cfg ConfigSource, now time.Time) []*localpb.BrokerInfo {
	if p == nil {
		return []*localpb.BrokerInfo{}
	}
	relays := make(map[string]bool)
	if cfg != nil {
		for _, entry := range cfg.Relays() {
			relays[entry.Address] = true
		}
	}
	usable := func(a config.AdvertisedAddr) bool {
		switch a.Kind {
		case config.AdvertisedKindDirect:
			return true
		case config.AdvertisedKindRelay:
			_, relay, ok := directory.RecognizeRelay(a.Addr)
			return ok && relays[relay]
		default:
			return false
		}
	}
	peers := p.Peers()
	out := make([]*localpb.BrokerInfo, 0, len(peers))
	for _, peer := range peers {
		out = append(out, peerBrokerInfoWithPeers(peer, peers, PeerLinkStatus{}, nil, usable, Reachability{}, false, now))
	}
	sortBrokerInfos(out)
	return out
}

// knownPeer reports whether the fingerprint has an entry, or belongs to a peer
// that appeared after the peer list was built; such a Broker may still be in the
// directory's NonPeers list, so IsPeer is asked again.
func (b *Broker) knownPeer(fingerprint []byte, infos []*localpb.BrokerInfo) bool {
	for _, info := range infos {
		if bytes.Equal(info.GetFingerprint(), fingerprint) {
			return true
		}
	}
	if b.deps.Pairing == nil || len(fingerprint) != len(pairing.Fingerprint{}) {
		return false
	}
	var fp pairing.Fingerprint
	copy(fp[:], fingerprint)
	return b.deps.Pairing.IsPeer(fp)
}
