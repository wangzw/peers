package broker

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Redial makes this Broker dial the paired peer named by req.Broker at once,
// whichever this side's role, waits as Connect does and reports how the link
// stands. It writes no audit record.
func (b *Broker) Redial(ctx context.Context, req *localpb.RedialRequest) (*localpb.RedialResponse, error) {
	if _, err := b.auditActor(ctx, req.GetAgentId()); err != nil {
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
	peer, ok := b.deps.Pairing.Peer(fingerprint)
	if !ok {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
			"no peer Broker has the alias or fingerprint %q", req.GetBroker()))
	}

	redialer, ok := b.deps.PeerLinks.(peerRedialer)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "method Redial not implemented")
	}

	alias := displayPeerAlias(peer)
	start := redialer.Redial(fingerprint)
	if start == RedialNoCandidates {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
			"no address of %s is known to this Broker; the link returns when %s connects to it", alias, alias))
	}

	var outcome localpb.ConnectLinkOutcome
	var st PeerLinkStatus
	switch start {
	case RedialStarted:
		st = b.waitForLink(ctx, fingerprint, redialLinkOutcome)
		outcome = redialLinkOutcome(st)
	case RedialEstablished:
		st = b.deps.PeerLinks.Status(fingerprint)
		outcome = redialLinkOutcome(st)
	case RedialNoRecord:
		outcome = localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED
	default:
		outcome = localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED
	}

	linkPath, relayAddress, statusDetail := b.connectLinkReport(peer, st, outcome)
	b.log.Info(EvPeerRedial, "fingerprint", peer.Fingerprint.String(), "alias", alias,
		"outcome", localpb.ConnectLinkOutcomeName(outcome))

	return &localpb.RedialResponse{
		Alias:        alias,
		Fingerprint:  append([]byte(nil), peer.Fingerprint[:]...),
		LinkOutcome:  outcome,
		LinkPath:     linkPath,
		RelayAddress: relayAddress,
		StatusDetail: statusDetail,
		Role:         peerRoleProto(peer.Role),
	}, nil
}

func peerRoleProto(role pairing.Role) localpb.PeerRole {
	switch role {
	case pairing.RoleDialer:
		return localpb.PeerRole_PEER_ROLE_DIALER
	case pairing.RoleAcceptor:
		return localpb.PeerRole_PEER_ROLE_ACCEPTOR
	default:
		return localpb.PeerRole_PEER_ROLE_UNSPECIFIED
	}
}
