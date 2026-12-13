package transfer

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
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

// Dispatch acts on one file delivery and returns a function the caller runs
// after reporting the delivery ACCEPTED, which sends any answer the delivery
// calls for.
func (e *Engine) Dispatch(ev *localpb.Delivery) func() {
	if ev == nil || ev.File == nil {
		return nil
	}
	fm := ev.File
	switch {
	case fm.GetOffer() != nil:
		return e.handleOffer(ev)
	case fm.GetAccept() != nil:
		return e.handleAccept(ev)
	case fm.GetDecline() != nil:
		return e.handleDecline(ev)
	}
	return nil
}

// handleOffer runs the offer check, the id check and the policy filter on one
// incoming offer.
func (e *Engine) handleOffer(ev *localpb.Delivery) func() {
	fm := ev.File
	offerID := fm.GetOfferId()
	peer := ev.GetSenderUniqueAddress()
	if _, ok := CheckOffer(fm, fingerprintOf(peer)); !ok {
		// A malformed offer is answered only when its id is one the Brokers
		// would carry an answer for, and is neither reported nor listed.
		if ValidOfferID(offerID) {
			return e.declineFunc(peer, offerID, "invalid_argument", "")
		}
		return nil
	}

	e.mu.Lock()
	_, taken := e.entries[offerID]
	closed := e.closed
	e.mu.Unlock()
	if closed {
		return nil
	}
	if taken {
		return e.declineFunc(peer, offerID, "invalid_argument", "")
	}

	local, agentID, ok := e.local()
	if !ok {
		return nil
	}
	policy, err := e.fetchPolicy(context.Background(), local, agentID)
	if err != nil {
		e.emitPolicyDecline(fm.GetOffer(), peer, offerID, "policy_unavailable", time.Time{})
		return e.declineFunc(peer, offerID, "policy_unavailable", "")
	}
	expires := incomingExpiry(fm.GetOffer(), policy)
	if !ev.GetSenderAllowed() {
		return e.declineFunc(peer, offerID, "sender_not_allowed", "")
	}
	offer := fm.GetOffer()
	if offer.GetDelivery() != deliveryInline {
		return e.declineFunc(peer, offerID, "not_supported", "")
	}

	dir, derr := OpenReceiveDir(policy, e.cfg.WorkDir, false,
		func(kind localpb.AuditEventKind, detail string) { e.reportEvent(local, agentID, kind, "", detail) })
	if derr != nil {
		e.emitPolicyDecline(offer, peer, offerID, "write_refused", expires)
		return e.declineFunc(peer, offerID, "write_refused", "")
	}
	dirPath := dir.Path()
	res, rerr := dir.Reserve(offer.GetSize(), policy)
	if rerr == nil {
		res.Release()
	}
	_ = dir.Close()
	if rerr != nil {
		reason := "quota"
		if errors.Is(rerr, ErrNoSpace) {
			reason = "no_space"
		}
		e.emitPolicyDecline(offer, peer, offerID, reason, expires)
		return e.declineFunc(peer, offerID, reason, "")
	}

	if !e.cfg.AcceptOffers {
		return e.declineFunc(peer, offerID, "not_supported", "")
	}

	ent := &entry{
		offerID:   offerID,
		peer:      peer,
		incoming:  true,
		offer:     offer,
		size:      int64(offer.GetSize()),
		sha256:    offer.GetSha256(),
		state:     StateOffered,
		expires:   expires,
		srcInfo:   sourceInfoFromOffer(offer, peer, expires),
		localInfo: &LocalInfo{ReceiveDir: dirPath},
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	if _, taken := e.entries[offerID]; taken {
		e.mu.Unlock()
		return e.declineFunc(peer, offerID, "invalid_argument", "")
	}
	e.addLocked(ent)
	e.transitionLocked(ent, StateOffered, KindOffered)
	e.mu.Unlock()
	return nil
}

// handleAccept acts on an accept for an outgoing offer.
func (e *Engine) handleAccept(ev *localpb.Delivery) func() {
	offerID := ev.File.GetOfferId()
	e.mu.Lock()
	ent := e.entries[offerID]
	if ent == nil || ent.incoming || ent.state != StateOffered {
		e.mu.Unlock()
		return nil
	}
	ent.token = ev.File.GetAccept().GetToken()
	e.transitionLocked(ent, StateAccepted, KindAccepted)
	e.mu.Unlock()
	return nil
}

// handleDecline acts on a decline for an outgoing offer.
func (e *Engine) handleDecline(ev *localpb.Delivery) func() {
	offerID := ev.File.GetOfferId()
	decline := ev.File.GetDecline()
	e.mu.Lock()
	ent := e.entries[offerID]
	if ent == nil || ent.incoming || ent.state != StateOffered {
		e.mu.Unlock()
		return nil
	}
	ent.reason = decline.GetReason()
	ent.srcInfo = &SourceInfo{DeclineNote: decline.GetNote()}
	e.transitionLocked(ent, StateDeclined, KindDeclined)
	e.mu.Unlock()
	return nil
}

// AcceptFile accepts one incoming offer and returns the receiving directory
// once the first accept send was attempted.
func (e *Engine) AcceptFile(ctx context.Context, offerID string) (string, error) {
	e.mu.Lock()
	ent := e.entries[offerID]
	if ent == nil {
		e.mu.Unlock()
		return "", &Error{Code: "not_found", Text: "no transfer " + offerID}
	}
	if !ent.incoming || ent.state != StateOffered {
		state := ent.state
		e.mu.Unlock()
		return "", &Error{Code: "invalid_argument", Text: fmt.Sprintf("transfer %s is %s, not waiting for a decision", offerID, state)}
	}
	offer := ent.offer
	peer := ent.peer
	e.mu.Unlock()

	local, agentID, ok := e.local()
	if !ok {
		return "", errEngineClosed
	}
	policy, err := e.fetchPolicy(ctx, local, agentID)
	if err != nil {
		return "", err
	}
	dir, derr := OpenReceiveDir(policy, e.cfg.WorkDir, true,
		func(kind localpb.AuditEventKind, detail string) { e.reportEvent(local, agentID, kind, "", detail) })
	if derr != nil {
		return "", &Error{Code: "invalid_argument", Text: derr.Error()}
	}
	dirPath := dir.Path()
	res, rerr := dir.Reserve(offer.GetSize(), policy)
	if rerr != nil {
		_ = dir.Close()
		var re *RoomError
		if errors.As(rerr, &re) {
			return "", &Error{Code: "quota_exceeded", Text: re.Error()}
		}
		return "", &Error{Code: "quota_exceeded", Text: rerr.Error()}
	}
	part, perr := dir.CreatePart(res)
	if perr != nil {
		_ = dir.Close()
		return "", &Error{Code: "quota_exceeded", Text: perr.Error()}
	}
	token := make([]byte, 32)
	if _, rndErr := rand.Read(token); rndErr != nil {
		_ = part.Abort()
		_ = dir.Close()
		return "", &Error{Code: "invalid_argument", Text: "cannot issue receive token: " + rndErr.Error()}
	}

	e.mu.Lock()
	if e.closed || ent.state != StateOffered {
		state := ent.state
		e.mu.Unlock()
		_ = part.Abort()
		_ = dir.Close()
		if state != StateOffered {
			return "", &Error{Code: "invalid_argument", Text: fmt.Sprintf("transfer %s is %s, not waiting for a decision", offerID, state)}
		}
		return "", errEngineClosed
	}
	ent.token = token
	ent.part = part
	ent.dir = dir
	ent.acceptMsgID = randomUUID()
	msgID := ent.acceptMsgID
	e.transitionLocked(ent, StateAccepted, 0)
	e.mu.Unlock()

	fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token}}}
	err = e.sendFileMessage(ctx, peer, fm, msgID)

	e.mu.Lock()
	if e.closed || ent.state != StateAccepted {
		e.mu.Unlock()
		return dirPath, nil
	}
	switch classifySend(err) {
	case sendOK, sendRetryable:
		// Success, or a retryable failure whose resend is #865's; the transfer
		// stays accepted.
		e.mu.Unlock()
	default:
		ent.reason = "expired"
		e.transitionLocked(ent, StateExpired, KindExpired)
		e.mu.Unlock()
		e.abortPart(ent)
	}
	return dirPath, nil
}

// DeclineFile declines one incoming offer with a note.
func (e *Engine) DeclineFile(ctx context.Context, offerID, note string) error {
	e.mu.Lock()
	ent := e.entries[offerID]
	if ent == nil {
		e.mu.Unlock()
		return &Error{Code: "not_found", Text: "no transfer " + offerID}
	}
	if !ent.incoming || ent.state != StateOffered {
		state := ent.state
		e.mu.Unlock()
		return &Error{Code: "invalid_argument", Text: fmt.Sprintf("transfer %s is %s, not waiting for a decision", offerID, state)}
	}
	peer := ent.peer
	msgID := randomUUID()
	ent.declineMsgID = msgID
	e.mu.Unlock()

	fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: "declined", Note: note}}}
	err := e.sendFileMessage(ctx, peer, fm, msgID)

	e.mu.Lock()
	if e.closed || ent.state != StateOffered {
		e.mu.Unlock()
		return nil
	}
	switch classifySend(err) {
	case sendOK, sendRetryable:
		e.transitionLocked(ent, StateDeclined, 0)
		e.mu.Unlock()
	default:
		ent.reason = "expired"
		e.transitionLocked(ent, StateExpired, KindExpired)
		e.mu.Unlock()
	}
	return nil
}

// declineFunc returns a closure that sends one decline.
func (e *Engine) declineFunc(peer, offerID, reason, note string) func() {
	return func() {
		msgID := randomUUID()
		fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: reason, Note: note}}}
		if err := e.sendFileMessage(context.Background(), peer, fm, msgID); err != nil {
			e.log.Warn("adapter: sending a file decline failed", "offer_id", offerID, "reason", reason, "error", err)
		}
	}
}

// emitPolicyDecline reports an offer the policy refused before the agent saw it.
func (e *Engine) emitPolicyDecline(offer *localpb.FileOffer, peer, offerID, reason string, expires time.Time) {
	if offer == nil || !e.cfg.AcceptOffers {
		return
	}
	e.enqueueReport(Event{
		Kind: KindDeclined,
		Transfer: Transfer{
			OfferID:  offerID,
			Peer:     peer,
			Name:     offer.GetName(),
			Incoming: true,
			Size:     int64(offer.GetSize()),
			SHA256:   offer.GetSha256(),
			Reason:   reason,
			State:    StateDeclined,
		},
		Source: sourceInfoFromOffer(offer, peer, expires),
	})
}

// fingerprintOf returns the full fingerprint after the last '@' of addr.
func fingerprintOf(addr string) string {
	if i := strings.LastIndexByte(addr, '@'); i >= 0 {
		return addr[i+1:]
	}
	return ""
}

// sourceInfoFromOffer builds the other side's member set for a notice.
func sourceInfoFromOffer(offer *localpb.FileOffer, sender string, expires time.Time) *SourceInfo {
	si := &SourceInfo{
		SenderAddress: sender,
		GivenPath:     offer.GetPath(),
		RealPath:      offer.GetRealPath(),
		Name:          offer.GetName(),
		PathType:      offer.GetPathType(),
		Size:          int64(offer.GetSize()),
		SHA256:        offer.GetSha256(),
		Mode:          offer.GetMode(),
		Modified:      offer.GetModified(),
		MediaType:     offer.GetMediaType(),
		Note:          offer.GetNote(),
		Expires:       expires,
	}
	if owner := offer.GetOwner(); owner != nil {
		si.OwnerUID = owner.GetUid()
		si.OwnerName = owner.GetName()
	}
	return si
}

// incomingExpiry returns the earlier of the offer's own lifetime and the
// receiver's files.offer_lifetime, counted from arrival.
func incomingExpiry(offer *localpb.FileOffer, p Policy) time.Time {
	now := time.Now()
	exp := now.Add(p.OfferLifetime)
	if ms := offer.GetExpiresInMs(); ms > 0 {
		if remote := now.Add(time.Duration(ms) * time.Millisecond); remote.Before(exp) {
			exp = remote
		}
	}
	return exp
}

// abortPart deletes an entry's part file and closes its directory outside the
// lock.
func (e *Engine) abortPart(ent *entry) {
	e.mu.Lock()
	part := ent.part
	dir := ent.dir
	ent.part = nil
	ent.dir = nil
	e.mu.Unlock()
	if part != nil {
		_ = part.Abort()
	}
	if dir != nil {
		_ = dir.Close()
	}
}
