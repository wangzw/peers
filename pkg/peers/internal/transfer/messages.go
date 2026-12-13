package transfer

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// errEngineClosed reports a call made after the engine closed.
var errEngineClosed = errors.New("transfer: the engine is closed")

// channelUnavailableText is the refusal of a file larger than InlineMax until
// the channel unit lands.
const channelUnavailableText = "channel delivery is not available yet"

// SendFile checks and opens path, returns the transfer in hashing, and hashes
// and sends the offer in the background.
func (e *Engine) SendFile(ctx context.Context, to, path string, o Options) (Offer, error) {
	local, agentID, ok := e.local()
	if !ok {
		return Offer{}, errEngineClosed
	}
	policy, err := e.fetchPolicy(ctx, local, agentID)
	if err != nil {
		return Offer{}, err
	}
	src, err := OpenSource(ctx, policy, SourceRequest{
		Path:      path,
		WorkDir:   e.cfg.WorkDir,
		NeverSend: e.cfg.NeverSend,
		Note:      o.Note,
		Report:    func(kind localpb.AuditEventKind, detail string) { e.reportEvent(local, agentID, kind, "", detail) },
		Log:       e.log,
	})
	if err != nil {
		return Offer{}, err
	}
	if src.delivery != deliveryInline {
		_ = src.Close()
		return Offer{}, &Error{Code: "invalid_argument", Text: channelUnavailableText}
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		_ = src.Close()
		return Offer{}, errEngineClosed
	}
	id := e.newEntryIDLocked()
	size := int64(src.size)
	delivery := src.delivery
	ent := &entry{
		offerID: id,
		peer:    to,
		source:  src,
		size:    size,
		state:   StateHashing,
		expires: time.Now().Add(policy.OfferLifetime),
	}
	e.addLocked(ent)
	e.mu.Unlock()

	go e.sendOffer(ent, policy)
	return Offer{OfferID: id, Delivery: delivery, Size: size, State: StateHashing}, nil
}

// fetchPolicy obtains and parses the policy, refusing a send whose policy is
// unavailable.
func (e *Engine) fetchPolicy(ctx context.Context, local localpb.LocalClient, agentID string) (Policy, error) {
	resp, err := local.GetFilePolicy(ctx, &localpb.FilePolicyRequest{AgentId: agentID})
	if err != nil {
		return Policy{}, &Error{Code: "invalid_argument", Text: "file policy unavailable: " + err.Error()}
	}
	p, err := ParsePolicy(resp)
	if err != nil {
		return Policy{}, &Error{Code: "invalid_argument", Text: "file policy unavailable: " + err.Error()}
	}
	return p, nil
}

// sendOffer hashes the source, builds the offer and sends it. It runs on its
// own goroutine after SendFile returned.
func (e *Engine) sendOffer(ent *entry, policy Policy) {
	src := ent.source
	if err := src.Hash(context.Background()); err != nil {
		e.mu.Lock()
		if !e.closed && ent.state == StateHashing {
			e.failLocked(ent, "source_changed", KindFailed)
		}
		e.mu.Unlock()
		e.cleanupSource(ent)
		return
	}
	offer := src.Offer()
	offer.ExpiresInMs = uint64(policy.OfferLifetime.Milliseconds())

	e.mu.Lock()
	if e.closed || ent.state != StateHashing {
		e.mu.Unlock()
		return
	}
	ent.sha256 = offer.GetSha256()
	ent.inline = src.Inline()
	msgID := randomUUID()
	ent.offerMsgID = msgID
	peer := ent.peer
	offerID := ent.offerID
	e.mu.Unlock()

	fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Offer{Offer: offer}}
	err := e.sendFileMessage(context.Background(), peer, fm, msgID)

	e.mu.Lock()
	if e.closed || ent.state != StateHashing {
		e.mu.Unlock()
		return
	}
	switch classifySend(err) {
	case sendOK:
		e.transitionLocked(ent, StateOffered, KindOfferSent)
		e.mu.Unlock()
	case sendBusy:
		ent.reason = "busy"
		e.transitionLocked(ent, StateDeclined, KindDeclined)
		e.mu.Unlock()
		e.cleanupSource(ent)
	case sendRetryable:
		// The offer stays in hashing for #865's resend; this unit sends once.
		e.mu.Unlock()
	default:
		e.transitionLocked(ent, StateExpired, KindExpired)
		e.mu.Unlock()
		e.cleanupSource(ent)
	}
}

// sendFileMessage sends one file message with messageID as its message id.
func (e *Engine) sendFileMessage(ctx context.Context, to string, fm *localpb.FileMessage, messageID string) error {
	local, agentID, ok := e.local()
	if !ok {
		return status.Error(codes.Unavailable, "the agent is not registered")
	}
	_, err := local.Send(ctx, &localpb.SendRequest{
		AgentId:   agentID,
		ToAddress: to,
		File:      fm,
		MessageId: messageID,
	})
	return err
}

// reportEvent sends one file security event to the Broker; a failure is logged
// and changes no transfer.
func (e *Engine) reportEvent(local localpb.LocalClient, agentID string, kind localpb.AuditEventKind, offerID, detail string) {
	if local == nil {
		return
	}
	_, err := local.ReportFileEvent(context.Background(), &localpb.FileEventRequest{
		AgentId: agentID,
		Kind:    kind,
		OfferId: offerID,
		Detail:  detail,
	})
	if err != nil {
		e.log.Warn("adapter: a file event report failed", "kind", kind.String(), "error", err)
	}
}

// sendOutcome classifies a file message send.
type sendOutcome int

const (
	sendOK sendOutcome = iota
	sendBusy
	sendRetryable
	sendDefinite
)

// classifySend classifies how a file message send ended.
func classifySend(err error) sendOutcome {
	if err == nil {
		return sendOK
	}
	if detail := errorDetailOf(err); detail != nil {
		switch detail.GetCode() {
		case localpb.ErrorCode_ERROR_CODE_BUSY:
			return sendBusy
		case localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN,
			localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
			localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED:
			return sendRetryable
		default:
			return sendDefinite
		}
	}
	if st, ok := status.FromError(err); ok && st != nil {
		switch st.Code() {
		case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.Unknown:
			return sendRetryable
		}
		return sendDefinite
	}
	return sendRetryable
}

// errorDetailOf returns the ErrorDetail one error carries, or nil.
func errorDetailOf(err error) *localpb.ErrorDetail {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok || st == nil {
		return nil
	}
	for _, d := range st.Details() {
		if detail, ok := d.(*localpb.ErrorDetail); ok {
			return detail
		}
	}
	return nil
}

// cleanupSource closes and drops one entry's outgoing source outside the lock.
func (e *Engine) cleanupSource(ent *entry) {
	e.mu.Lock()
	src := ent.source
	ent.source = nil
	e.mu.Unlock()
	if src != nil {
		_ = src.Close()
	}
}
