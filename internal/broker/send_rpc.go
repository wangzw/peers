package broker

import (
	"context"
	"errors"
	"time"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Send serves the Local Send RPC. The caller must be a registered Agent of its
// own account; the send runs synchronously and its result is returned unchanged
// as a gRPC status with exactly one ErrorDetail on failure.
func (b *Broker) Send(ctx context.Context, req *localpb.SendRequest) (*localpb.SendResponse, error) {
	// The budget is counted from here, before any Broker lock, so a delay
	// before the delivery starts still comes out of it.
	entry := time.Now()
	var budget sendBudget
	if b.deps.Delivery != nil {
		budget = b.deps.Delivery.budgetAt(ctx, entry)
	}

	if _, err := b.agentFor(ctx, req.GetAgentId()); err != nil {
		return nil, toStatus(err)
	}

	snap, ok := b.lookupAgent(AgentID(req.GetAgentId()))
	if !ok {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED,
			"agent %q is not registered for this account", req.GetAgentId()))
	}
	if b.deps.Delivery == nil {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL,
			"message delivery is not assembled"))
	}

	text, file := req.GetMessage(), req.GetFile()
	if (text == "") == (file == nil) {
		return nil, toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			"a send carries a message or a file, not both, and not neither"))
	}

	if err := b.deps.Delivery.sendWithin(ctx, viewOf(snap), req.GetToAddress(), text, file, req.GetMessageId(), budget); err != nil {
		return nil, toStatus(b.decoratePeerUnreachable(err, req.GetToAddress()))
	}
	return &localpb.SendResponse{}, nil
}

// decoratePeerUnreachable appends the local-only reason to a peer_unreachable
// error only when this Broker is the acceptor for that peer: a local-only
// Broker keeps no listener, so such a peer cannot reach it.
func (b *Broker) decoratePeerUnreachable(err error, toAddress string) error {
	var e *Error
	if !errors.As(err, &e) || e.Code != localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE {
		return err
	}
	degraded := b.degradedState()
	if degraded == nil ||
		degraded.Level != localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY ||
		degraded.Reason == "" {
		return err
	}
	if !b.sendPeerIsAcceptor(toAddress) {
		return err
	}
	e.Message += "; " + degraded.Reason
	return err
}

// sendPeerIsAcceptor reports whether the address names exactly one peer and this
// Broker is that peer's acceptor, the side that runs no listener when local
// only.
func (b *Broker) sendPeerIsAcceptor(toAddress string) bool {
	addr, err := parseTargetAddress(toAddress)
	if err != nil || b.deps.Delivery == nil {
		return false
	}
	matches := b.matchBrokers(addr.Broker)
	if len(matches) != 1 || matches[0].Self {
		return false
	}
	peers := b.deps.Delivery.deps.Peers
	if peers == nil {
		return false
	}
	return peers.Role(matches[0].Fingerprint) == pairing.RoleAcceptor
}
