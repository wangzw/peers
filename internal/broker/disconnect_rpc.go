package broker

import (
	"context"
	"strings"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/pairing"
)

// resolvePeerRef reads a peer Broker reference: an alias, or 8 or more hex
// digits of a fingerprint. This Broker's own match is ignored. One peer must
// match; several are an ambiguity that lists every candidate.
func (b *Broker) resolvePeerRef(ref string) (pairing.Fingerprint, *Error) {
	if ref == "" {
		return pairing.Fingerprint{}, Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			"broker is required: give the peer's alias or 8 or more hex digits of its fingerprint")
	}
	brokerRef, ok := ParseBrokerRef(ref)
	if !ok {
		return pairing.Fingerprint{}, Errorf(localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
			"no peer Broker has the alias or fingerprint %q", ref)
	}
	var peers []brokerMatch
	for _, m := range b.matchBrokers(brokerRef) {
		if !m.Self {
			peers = append(peers, m)
		}
	}
	switch len(peers) {
	case 0:
		return pairing.Fingerprint{}, Errorf(localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
			"no peer Broker has the alias or fingerprint %q", ref)
	case 1:
		return peers[0].Fingerprint, nil
	default:
		labels := make([]string, 0, len(peers))
		for _, m := range peers {
			labels = append(labels, brokerLabel(m))
		}
		return pairing.Fingerprint{}, Errorf(localpb.ErrorCode_ERROR_CODE_AMBIGUOUS,
			"%q names several Brokers: %s", ref, strings.Join(labels, ", "))
	}
}

// Disconnect removes one peer from the pairing table. The link is closed by
// pairing through the injected transport, so the handler must not call
// PeerLinks.Drop.
func (b *Broker) Disconnect(ctx context.Context, req *localpb.DisconnectRequest) (*localpb.DisconnectResponse, error) {
	actor, err := b.auditActor(ctx, req.GetAgentId())
	if err != nil {
		return nil, toStatus(err)
	}
	if b.deps.Pairing == nil || b.deps.PeerLinks == nil {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL,
			"peer management is not available in this Broker"))
	}

	fingerprint, refErr := b.resolvePeerRef(req.GetBroker())
	if refErr != nil {
		return nil, toStatus(refErr)
	}

	// Read the alias before Unpair removes the entry: the audit record and the
	// log line name the peer by the alias Alias returns.
	alias, _ := b.deps.Pairing.Alias(fingerprint)
	if err := b.deps.Pairing.Unpair(fingerprint); err != nil {
		return nil, toStatus(unpairError(err))
	}
	if b.deps.Reachability != nil {
		b.deps.Reachability.PairingUnpaired(fingerprint)
	}
	// Unpairing is the only event that forgets a peer's inbound buckets; a
	// dropped link keeps them so a reconnect cannot refresh the quota.
	if b.deps.Delivery != nil {
		b.deps.Delivery.inbound.dropPeer(fingerprint)
	}

	b.deps.Config.Audit(unpairedEvent(actor, fingerprint, alias))
	b.log.Info(EvPeerUnpaired, "fingerprint", fingerprint.String(), "alias", alias)
	return &localpb.DisconnectResponse{}, nil
}
