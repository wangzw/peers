package transfer

import (
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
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

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		_ = src.Close()
		return Offer{}, errEngineClosed
	}
	id := e.newOfferIDLocked()
	size := int64(src.size)
	delivery := src.delivery
	ent := &entry{
		offerID:      id,
		peer:         to,
		name:         src.name,
		source:       src,
		size:         size,
		delivery:     delivery,
		state:        StateHashing,
		resumeWindow: policy.ResumeWindow,
		stallTimeout: policy.StallTimeout,
	}
	e.addLocked(ent)
	// Add while the table lock is held and the engine is open, so Close cannot
	// start its Wait between the check and the Add.
	e.bg.Add(1)
	e.mu.Unlock()

	go func() {
		defer e.bg.Done()
		e.sendOffer(ent, policy)
	}()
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

// beforeOfferResend runs after a retryable first offer send releases the table
// lock and before it starts the resend. Tests set it to hold the send.
var beforeOfferResend func()

// sendOffer hashes the source, builds the offer and sends it. It runs on its
// own goroutine after SendFile returned.
func (e *Engine) sendOffer(ent *entry, policy Policy) {
	// The source pointer is guarded by e.mu; its file operations are serialized
	// by opMu, so a cancel during hashing waits for the read and closes the
	// descriptor afterwards.
	e.mu.Lock()
	src := ent.source
	startable := src != nil && !e.closed && ent.state == StateHashing
	e.mu.Unlock()
	if !startable {
		return
	}
	ent.opMu.Lock()
	e.mu.Lock()
	ok := ent.source == src && !e.closed && ent.state == StateHashing
	e.mu.Unlock()
	if !ok {
		ent.opMu.Unlock()
		return
	}
	openDelivery := src.delivery
	err := src.Hash(e.ctx)
	if err == nil && src.delivery != openDelivery {
		// The file grew past the inline limit between its open and its hash, so
		// the delivery chosen at open no longer matches its content.
		err = ErrSourceChanged
	}
	delivery := src.delivery
	size := int64(src.size)
	var offer *localpb.FileOffer
	var inline []byte
	var priv *ecdh.PrivateKey
	if err == nil {
		offer = src.Offer()
		offer.ExpiresInMs = uint64(policy.OfferLifetime.Milliseconds())
		if delivery == deliveryInline {
			inline = src.Inline()
		} else {
			var pub []byte
			priv, pub, err = newEphemeralKey()
			if err == nil {
				offer.Key = pub
			}
		}
	}
	ent.opMu.Unlock()

	if err != nil {
		// A hash that differs from the one the descriptor promised, or a file
		// that grew past the inline limit, is a changed source.
		e.mu.Lock()
		var ev *Event
		if !e.closed && ent.state == StateHashing {
			ev = e.failLocked(ent, "source_changed", KindFailed)
		}
		e.mu.Unlock()
		e.cleanupSource(ent)
		e.enqueueEvent(ev)
		return
	}

	e.mu.Lock()
	if e.closed || ent.state != StateHashing {
		e.mu.Unlock()
		return
	}
	ent.sha256 = offer.GetSha256()
	ent.size = size
	ent.inline = inline
	ent.privateKey = priv
	// The offer's lifetime counts from its first send, not from SendFile.
	ent.expires = e.clock.now().Add(policy.OfferLifetime)
	e.armOfferBoundLocked(ent)
	ent.srcInfo = &SourceInfo{Expires: ent.expires}
	msgID := randomUUID()
	ent.offerMsgID = msgID
	peer := ent.peer
	offerID := ent.offerID
	e.mu.Unlock()

	fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Offer{Offer: offer}}
	// sendMu orders this send against a cancel, which takes it before it sends a
	// cancelled result.
	ent.sendMu.Lock()
	e.mu.Lock()
	proceed := !e.closed && ent.state == StateHashing
	e.mu.Unlock()
	if !proceed {
		ent.sendMu.Unlock()
		return
	}
	err = e.sendFileMessage(e.ctx, peer, fm, msgID)

	e.mu.Lock()
	if e.closed || ent.state != StateHashing {
		// A reply or lifetime expiry moved it out of hashing, or Close began.
		e.mu.Unlock()
		ent.sendMu.Unlock()
		return
	}
	outcome := classifySend(err)
	switch outcome {
	case sendOK, sendRetryable:
		// A retryable failure leaves the offer out, waiting for a decision; the
		// message is sent again until the lifetime ends.
		e.reportOfferSentLocked(ent)
		e.mu.Unlock()
		ent.sendMu.Unlock()
		if outcome == sendRetryable {
			if hook := beforeOfferResend; hook != nil {
				hook()
			}
			e.startResend(e.offerResend(ent, peer, fm, msgID), err)
		}
	case sendBusy:
		ent.reason = "busy"
		ev := e.endLocked(ent, StateDeclined, KindDeclined)
		e.mu.Unlock()
		ent.sendMu.Unlock()
		e.cleanupSource(ent)
		e.enqueueEvent(ev)
	default:
		ent.reason = "expired"
		ev := e.endLocked(ent, StateExpired, KindExpired)
		e.mu.Unlock()
		ent.sendMu.Unlock()
		e.cleanupSource(ent)
		e.enqueueEvent(ev)
	}
}

// reportOfferSentLocked reports offer_sent for an outgoing offer whose first
// send has begun and that has not reported it yet, moving it to offered; the
// caller holds e.mu.
func (e *Engine) reportOfferSentLocked(ent *entry) {
	if ent.state != StateHashing || ent.offerMsgID == "" || ent.offerSent {
		return
	}
	ent.offerSent = true
	e.transitionLocked(ent, StateOffered, KindOfferSent)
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
	_, err := local.ReportFileEvent(e.ctx, &localpb.FileEventRequest{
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

// cleanupSource clears and closes one entry's outgoing source and inline buffer.
func (e *Engine) cleanupSource(ent *entry) {
	e.mu.Lock()
	src := ent.source
	ent.source = nil
	ent.inline = nil
	e.mu.Unlock()
	if src == nil {
		return
	}
	ent.opMu.Lock()
	_ = src.Close()
	ent.opMu.Unlock()
}

// takeResourcesLocked clears and returns an entry's file resources; the caller
// holds e.mu and releases them with releaseResources. direct is closed first so
// a direct-copy goroutine blocked on its socket stops before opMu is taken.
func takeResourcesLocked(ent *entry) (part *Part, dir *ReceiveDir, src *Source, direct *directState) {
	part, dir, src, direct = ent.part, ent.dir, ent.source, ent.direct
	ent.part, ent.dir, ent.source, ent.direct = nil, nil, nil, nil
	ent.inline = nil
	ent.acceptKey = nil
	return part, dir, src, direct
}

// releaseResources frees file resources under ent.opMu, then closes the
// direct-copy socket and listener.
func releaseResources(ent *entry, part *Part, dir *ReceiveDir, src *Source, direct *directState) {
	ent.opMu.Lock()
	if part != nil {
		_ = part.Abort()
	}
	if dir != nil {
		_ = dir.Close()
	}
	if src != nil {
		_ = src.Close()
	}
	ent.opMu.Unlock()
	closeDirectState(direct)
}

// Dispatch acts on one file delivery and returns a function the caller runs
// after reporting the delivery ACCEPTED, which sends any answer the delivery
// calls for.
func (e *Engine) Dispatch(ev *localpb.Delivery) func() {
	if ev == nil || ev.File == nil {
		return nil
	}
	fm := ev.File
	var after func()
	switch {
	case fm.GetOffer() != nil:
		after = e.handleOffer(ev)
	case fm.GetAccept() != nil:
		after = e.handleAccept(ev)
	case fm.GetDecline() != nil:
		after = e.handleDecline(ev)
	case fm.GetContent() != nil:
		after = e.handleContent(ev)
	case fm.GetResult() != nil:
		after = e.handleResult(ev)
	}
	return e.trackAfter(after)
}

// trackAfter wraps an answer closure so Close waits for it, and so it does
// nothing once the engine has closed. The Add happens under the table lock while
// the engine is open, so it cannot race Close's Wait.
func (e *Engine) trackAfter(f func()) func() {
	if f == nil {
		return nil
	}
	return func() {
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return
		}
		e.bg.Add(1)
		e.mu.Unlock()
		defer e.bg.Done()
		f()
	}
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
			return e.declineFunc(peer, offerID, "invalid_argument", "", e.offerExpiry(fm.GetOffer()))
		}
		return nil
	}

	e.mu.Lock()
	e.pruneFinishedLocked(e.clock.now())
	_, taken := e.entries[offerID]
	closed := e.closed
	e.mu.Unlock()
	if closed {
		return nil
	}
	if taken {
		return e.declineFunc(peer, offerID, "invalid_argument", "", e.offerExpiry(fm.GetOffer()))
	}

	local, agentID, ok := e.local()
	if !ok {
		return nil
	}
	policy, err := e.fetchPolicy(e.ctx, local, agentID)
	if err != nil {
		e.emitPolicyDecline(fm.GetOffer(), peer, offerID, "policy_unavailable", time.Time{})
		return e.declineFunc(peer, offerID, "policy_unavailable", "", e.offerExpiry(fm.GetOffer()))
	}
	expires := e.incomingExpiry(fm.GetOffer(), policy)
	if !ev.GetSenderAllowed() {
		return e.declineFunc(peer, offerID, "sender_not_allowed", "", expires)
	}
	offer := fm.GetOffer()
	dir, derr := OpenReceiveDir(policy, e.cfg.WorkDir, false,
		func(kind localpb.AuditEventKind, detail string) { e.reportEvent(local, agentID, kind, "", detail) })
	if derr != nil {
		e.emitPolicyDecline(offer, peer, offerID, "write_refused", expires)
		return e.declineFunc(peer, offerID, "write_refused", "", expires)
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
		return e.declineFunc(peer, offerID, reason, "", expires)
	}

	if !e.cfg.AcceptOffers {
		return e.declineFunc(peer, offerID, "not_supported", "", expires)
	}

	ent := &entry{
		offerID:      offerID,
		peer:         peer,
		incoming:     true,
		name:         offer.GetName(),
		offer:        offer,
		size:         int64(offer.GetSize()),
		sha256:       offer.GetSha256(),
		delivery:     offer.GetDelivery(),
		state:        StateOffered,
		expires:      expires,
		srcInfo:      sourceInfoFromOffer(offer, peer, expires),
		localInfo:    &LocalInfo{ReceiveDir: dirPath},
		resumeWindow: policy.ResumeWindow,
		stallTimeout: policy.StallTimeout,
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	if _, taken := e.entries[offerID]; taken {
		e.mu.Unlock()
		return e.declineFunc(peer, offerID, "invalid_argument", "", expires)
	}
	e.addLocked(ent)
	e.armOfferBoundLocked(ent)
	e.transitionLocked(ent, StateOffered, KindOffered)
	e.mu.Unlock()
	return nil
}

// handleAccept acts on an accept for an outgoing offer. An accept may arrive
// while the offer's first send is in flight; it is acted on without waiting for
// that send and reports offer_sent first when that has not been reported.
func (e *Engine) handleAccept(ev *localpb.Delivery) func() {
	offerID := ev.File.GetOfferId()
	e.mu.Lock()
	ent := e.entries[offerID]
	if ent == nil || ent.incoming || (ent.state != StateOffered && ent.state != StateHashing) {
		e.mu.Unlock()
		return nil
	}
	e.reportOfferSentLocked(ent)
	accept := ev.File.GetAccept()
	ent.token = accept.GetToken()
	if peer := ev.GetSenderUniqueAddress(); peer != "" {
		// The accept delivery names the receiving agent by its unique address
		// with its Broker's full fingerprint, the form the Broker holds for the
		// offer, so later messages and the Transfer stream use it.
		ent.peer = peer
	}
	if ent.delivery == deliveryChannel {
		if dc := accept.GetLocalDirectCopy(); dc != nil {
			// The receiver asked for a direct copy. No key is used on that path;
			// the receiver's public key is kept for a fallback to the sealed path.
			ent.acceptKey = append([]byte(nil), accept.GetKey()...)
			ent.direct = &directState{
				socketPath: dc.GetSocketPath(),
				token:      append([]byte(nil), dc.GetToken()...),
			}
			e.stopOfferBoundLocked(ent)
			e.markProgressLocked(ent)
			e.armTotalBoundLocked(ent)
			e.transitionLocked(ent, StateAccepted, KindAccepted)
			e.mu.Unlock()
			return func() { e.startDirectSend(ent) }
		}
		var secret []byte
		var keyErr error
		if ent.privateKey != nil {
			secret, keyErr = agreeSecret(ent.privateKey, accept.GetKey())
		} else {
			keyErr = errBadKey
		}
		if keyErr != nil {
			ev := e.failLocked(ent, "protocol_error", KindFailed)
			msgID := randomUUID()
			ent.resultMsgID = msgID
			peer, offerID := ent.peer, ent.offerID
			part, dir, src, direct := takeResourcesLocked(ent)
			e.mu.Unlock()
			releaseResources(ent, part, dir, src, direct)
			e.enqueueEvent(ev)
			return func() {
				e.sendResult(ent, peer, offerID, "failed", "protocol_error", 0, false, msgID)
			}
		}
		ent.secret = secret
		e.stopOfferBoundLocked(ent)
		e.markProgressLocked(ent)
		e.armTotalBoundLocked(ent)
		e.transitionLocked(ent, StateAccepted, KindAccepted)
		e.mu.Unlock()
		return func() { e.startChannelSend(ent) }
	}
	e.stopOfferBoundLocked(ent)
	e.markProgressLocked(ent)
	e.transitionLocked(ent, StateAccepted, KindAccepted)
	e.mu.Unlock()
	return func() { e.sendInlineContent(ent) }
}

// handleDecline acts on a decline for an outgoing offer. A decline may arrive
// while the offer's first send is in flight; it is acted on without waiting for
// that send and reports offer_sent first when that has not been reported.
func (e *Engine) handleDecline(ev *localpb.Delivery) func() {
	offerID := ev.File.GetOfferId()
	decline := ev.File.GetDecline()
	e.mu.Lock()
	ent := e.entries[offerID]
	if ent == nil || ent.incoming || (ent.state != StateOffered && ent.state != StateHashing) {
		e.mu.Unlock()
		return nil
	}
	e.reportOfferSentLocked(ent)
	ent.reason = decline.GetReason()
	ent.srcInfo = &SourceInfo{DeclineNote: decline.GetNote()}
	event := e.endLocked(ent, StateDeclined, KindDeclined)
	part, dir, src, direct := takeResourcesLocked(ent)
	e.mu.Unlock()
	releaseResources(ent, part, dir, src, direct)
	e.enqueueEvent(event)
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
	if !ent.incoming || ent.state != StateOffered || ent.deciding || ent.declinePending {
		state := ent.state
		e.mu.Unlock()
		return "", &Error{Code: "invalid_argument", Text: fmt.Sprintf("transfer %s is %s, not waiting for a decision", offerID, state)}
	}
	ent.deciding = true
	offer := ent.offer
	peer := ent.peer
	e.mu.Unlock()

	release := func() {
		e.mu.Lock()
		if ent.state == StateOffered {
			ent.deciding = false
			// The offer's lifetime was paused while the decision was accepted.
			e.armOfferBoundLocked(ent)
		}
		e.mu.Unlock()
	}

	local, agentID, ok := e.local()
	if !ok {
		release()
		return "", errEngineClosed
	}
	policy, err := e.fetchPolicy(ctx, local, agentID)
	if err != nil {
		release()
		return "", err
	}
	dir, derr := OpenReceiveDir(policy, e.cfg.WorkDir, true,
		func(kind localpb.AuditEventKind, detail string) { e.reportEvent(local, agentID, kind, "", detail) })
	if derr != nil {
		release()
		return "", &Error{Code: "invalid_argument", Text: derr.Error()}
	}
	dirPath := dir.Path()
	res, rerr := dir.Reserve(offer.GetSize(), policy)
	if rerr != nil {
		_ = dir.Close()
		release()
		var re *RoomError
		if errors.As(rerr, &re) {
			return "", &Error{Code: "quota_exceeded", Text: re.Error()}
		}
		return "", &Error{Code: "quota_exceeded", Text: rerr.Error()}
	}
	part, perr := dir.CreatePart(res)
	if perr != nil {
		res.Release()
		_ = dir.Close()
		release()
		dirErr := &DirError{Dir: dirPath, Cause: causeOf(perr).Error()}
		return "", &Error{Code: "invalid_argument", Text: dirErr.Error()}
	}
	token := make([]byte, 32)
	if _, rndErr := rand.Read(token); rndErr != nil {
		_ = part.Abort()
		_ = dir.Close()
		release()
		return "", &Error{Code: "invalid_argument", Text: "cannot issue receive token: " + rndErr.Error()}
	}
	var priv *ecdh.PrivateKey
	var pub []byte
	if offer.GetDelivery() == deliveryChannel {
		priv, pub, err = newEphemeralKey()
		if err != nil {
			_ = part.Abort()
			_ = dir.Close()
			release()
			return "", &Error{Code: "invalid_argument", Text: "cannot make the receive key: " + err.Error()}
		}
	}
	var direct *directState
	if offer.GetDelivery() == deliveryChannel {
		directToken := make([]byte, 32)
		if _, rndErr := rand.Read(directToken); rndErr != nil {
			_ = part.Abort()
			_ = dir.Close()
			release()
			return "", &Error{Code: "invalid_argument", Text: "cannot issue direct-copy token: " + rndErr.Error()}
		}
		if l, lerr := newDirectListener(); lerr == nil {
			direct = &directState{listener: l, socketPath: l.path, token: directToken}
		} else {
			e.log.Warn("adapter: direct copy unavailable; using the sealed channel", "offer_id", offerID, "error", lerr)
		}
	}

	e.mu.Lock()
	if e.closed || ent.state != StateOffered {
		state := ent.state
		e.mu.Unlock()
		closeDirectState(direct)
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
	ent.privateKey = priv
	ent.direct = direct
	ent.acceptMsgID = randomUUID()
	ent.deciding = false
	msgID := ent.acceptMsgID
	ent.resumeWindow = policy.ResumeWindow
	ent.stallTimeout = policy.StallTimeout
	e.stopOfferBoundLocked(ent)
	e.markProgressLocked(ent)
	e.armTotalBoundLocked(ent)
	e.transitionLocked(ent, StateAccepted, 0)
	e.mu.Unlock()

	var localDirect *localpb.LocalDirectCopy
	if direct != nil {
		localDirect = &localpb.LocalDirectCopy{SocketPath: direct.socketPath, Token: append([]byte(nil), direct.token...)}
	}
	fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: pub, LocalDirectCopy: localDirect}}}
	err = e.sendFileMessage(ctx, peer, fm, msgID)

	e.mu.Lock()
	if e.closed || ent.state != StateAccepted {
		e.mu.Unlock()
		return dirPath, nil
	}
	switch classifySend(err) {
	case sendOK:
		// The transfer stays accepted.
		e.mu.Unlock()
		e.afterAcceptSent(ent)
	case sendRetryable:
		e.mu.Unlock()
		if ent.delivery == deliveryChannel {
			e.startResend(e.acceptResendChannel(ent, token, pub, msgID), err)
		} else {
			e.startResend(e.acceptResend(ent, token, msgID), err)
		}
	default:
		ent.reason = "expired"
		ev := e.endLocked(ent, StateExpired, KindExpired)
		rp, rd, rs, rdc := takeResourcesLocked(ent)
		e.mu.Unlock()
		releaseResources(ent, rp, rd, rs, rdc)
		e.enqueueEvent(ev)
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
	if !ent.incoming || ent.state != StateOffered || ent.deciding || ent.declinePending {
		state := ent.state
		e.mu.Unlock()
		return &Error{Code: "invalid_argument", Text: fmt.Sprintf("transfer %s is %s, not waiting for a decision", offerID, state)}
	}
	ent.deciding = true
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
	case sendOK:
		ent.reason = "declined"
		ent.deciding = false
		e.endLocked(ent, StateDeclined, 0)
		e.mu.Unlock()
	case sendRetryable:
		// The decision stands while the decline is sent again; the offer's own
		// lifetime still ends it, and a successful send ends it declined. The
		// lifetime may have passed while the decision was being sent, so its
		// timer is armed again.
		ent.deciding = false
		ent.declinePending = true
		e.armOfferBoundLocked(ent)
		e.mu.Unlock()
		e.startResend(e.declineResend(ent, "declined", note, msgID), err)
	default:
		ent.reason = "expired"
		ent.deciding = false
		ev := e.endLocked(ent, StateExpired, KindExpired)
		e.mu.Unlock()
		e.enqueueEvent(ev)
	}
	return nil
}

// declineFunc returns a closure that sends one decline and retries it after a
// retryable failure until the offer's lifetime ends.
func (e *Engine) declineFunc(peer, offerID, reason, note string, expires time.Time) func() {
	return func() { e.sendDeclineRetrying(peer, offerID, reason, note, expires) }
}

// sendDecline sends one decline without retrying; a failure is logged and
// changes no transfer.
func (e *Engine) sendDecline(peer, offerID, reason, note string) {
	msgID := randomUUID()
	fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: reason, Note: note}}}
	if err := e.sendFileMessage(e.ctx, peer, fm, msgID); err != nil {
		e.log.Warn("adapter: sending a file decline failed", "offer_id", offerID, "reason", reason, "error", err)
	}
}

// sendDeclineRetrying sends one decline and, after a retryable failure, sends
// it again until the offer's lifetime ends.
func (e *Engine) sendDeclineRetrying(peer, offerID, reason, note string, expires time.Time) {
	msgID := randomUUID()
	fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: reason, Note: note}}}
	err := e.sendFileMessage(e.ctx, peer, fm, msgID)
	if err != nil {
		e.log.Warn("adapter: sending a file decline failed", "offer_id", offerID, "reason", reason, "error", err)
	}
	if !expires.IsZero() {
		e.startResend(e.offerDeclineResend(peer, offerID, reason, note, msgID, expires), err)
	}
}

// offerExpiry returns when an offer's own lifetime ends, counted from now, or
// the zero time when the offer carries none.
func (e *Engine) offerExpiry(offer *localpb.FileOffer) time.Time {
	if ms := offer.GetExpiresInMs(); ms > 0 {
		return e.clock.now().Add(time.Duration(ms) * time.Millisecond)
	}
	return time.Time{}
}

// emitPolicyDecline reports an offer the policy refused before the agent saw it.
func (e *Engine) emitPolicyDecline(offer *localpb.FileOffer, peer, offerID, reason string, expires time.Time) {
	if offer == nil || !e.cfg.AcceptOffers {
		return
	}
	e.mu.Lock()
	closed := e.closed
	e.mu.Unlock()
	if closed {
		return
	}
	e.enqueueReport(Event{
		Kind: KindDeclined,
		Transfer: Transfer{
			OfferID:  offerID,
			Peer:     peer,
			Name:     offer.GetName(),
			Delivery: offer.GetDelivery(),
			Incoming: true,
			Size:     int64(offer.GetSize()),
			SHA256:   offer.GetSha256(),
			Reason:   reason,
			State:    StateDeclined,
			Ended:    time.Now(),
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
func (e *Engine) incomingExpiry(offer *localpb.FileOffer, p Policy) time.Time {
	now := e.clock.now()
	exp := now.Add(p.OfferLifetime)
	if ms := offer.GetExpiresInMs(); ms > 0 {
		if remote := now.Add(time.Duration(ms) * time.Millisecond); remote.Before(exp) {
			exp = remote
		}
	}
	return exp
}

// sendInlineContent sends the hashed buffer once the accept arrived.
func (e *Engine) sendInlineContent(ent *entry) {
	e.mu.Lock()
	if e.closed || ent.incoming || ent.state != StateAccepted || ent.source == nil {
		e.mu.Unlock()
		return
	}
	offerID := ent.offerID
	peer := ent.peer
	token := append([]byte(nil), ent.token...)
	src := ent.source
	if ent.contentMsgID == "" {
		ent.contentMsgID = randomUUID()
	}
	msgID := ent.contentMsgID
	e.transitionLocked(ent, StateTransferring, 0)
	e.mu.Unlock()

	// Read the source under opMu, so a cancel cannot close it mid-read.
	ent.opMu.Lock()
	e.mu.Lock()
	ok := ent.source == src && !e.closed && ent.state == StateTransferring
	e.mu.Unlock()
	if !ok {
		ent.opMu.Unlock()
		return
	}
	unchangedErr := src.Unchanged()
	name := src.name
	mediaType := src.mediaType
	raw := src.Inline()
	ent.opMu.Unlock()
	if unchangedErr != nil {
		e.senderFail(ent, "source_changed")
		return
	}

	e.mu.Lock()
	if e.closed || ent.state != StateTransferring {
		// A cancel ended the transfer before the content went out.
		e.mu.Unlock()
		return
	}
	e.mu.Unlock()

	fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{
		Token:     token,
		Raw:       raw,
		Name:      name,
		MediaType: mediaType,
	}}}
	e.mu.Lock()
	if e.closed || ent.state != StateTransferring {
		e.mu.Unlock()
		return
	}
	ent.contentMsg = fm
	e.mu.Unlock()
	if err := e.sendFileMessage(e.ctx, peer, fm, msgID); err != nil {
		if classifySend(err) == sendRetryable {
			// The transfer stays transferring while the content is sent again.
			e.startResend(e.contentResend(ent, fm, msgID), err)
			return
		}
		e.senderFail(ent, "connection_lost")
	}
}

// senderFail ends an outgoing transfer failed with reason and files it.
func (e *Engine) senderFail(ent *entry, reason string) {
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		return
	}
	ev := e.failLocked(ent, reason, KindFailed)
	if ent.resultMsgID == "" {
		ent.resultMsgID = randomUUID()
	}
	peer := ent.peer
	offerID := ent.offerID
	msgID := ent.resultMsgID
	part, dir, src, direct := takeResourcesLocked(ent)
	e.mu.Unlock()
	releaseResources(ent, part, dir, src, direct)
	e.enqueueEvent(ev)
	e.sendResult(ent, peer, offerID, "failed", reason, 0, securityReason(reason), msgID)
}

// beforeContentFail runs at the start of an inline content failure. Tests set
// it to hold the failure while the engine closes.
var beforeContentFail func()

// inlineContentRejection returns the failure reason for content that fails the
// token or length check, or "" when both match.
func inlineContentRejection(token []byte, size int64, content *localpb.FileContent) string {
	if len(token) != 32 || subtle.ConstantTimeCompare(token, content.GetToken()) != 1 {
		return "token_rejected"
	}
	if int64(len(content.GetRaw())) != size {
		return "size_mismatch"
	}
	return ""
}

// failContent ends an inline receipt failed with reason, releases its
// resources and enqueues the failed report. The caller holds ent.opMu when held
// is true.
func (e *Engine) failContent(ent *entry, offerID, peer, reason string, held bool) func() {
	if hook := beforeContentFail; hook != nil {
		hook()
	}
	e.mu.Lock()
	if ent.state.terminal() {
		// Another path already ended the transfer; it frees the part.
		e.mu.Unlock()
		if held {
			ent.opMu.Unlock()
		}
		return nil
	}
	if ent.publishing {
		ent.publishing = false
		if ent.pubDone != nil {
			close(ent.pubDone)
			ent.pubDone = nil
		}
	}
	if e.closed {
		// Close leaves a publication's resources to this path.
		part, dir, src, direct := takeResourcesLocked(ent)
		e.mu.Unlock()
		if held {
			ent.opMu.Unlock()
			closeDirectState(direct)
			if part != nil {
				_ = part.Abort()
			}
			if dir != nil {
				_ = dir.Close()
			}
		} else {
			releaseResources(ent, part, dir, src, direct)
		}
		return nil
	}
	ev := e.failLocked(ent, reason, KindFailed)
	if ent.resultMsgID == "" {
		ent.resultMsgID = randomUUID()
	}
	msgID := ent.resultMsgID
	failPart, failDir, failSrc, failDirect := takeResourcesLocked(ent)
	e.mu.Unlock()
	if held {
		ent.opMu.Unlock()
		closeDirectState(failDirect)
		if failPart != nil {
			_ = failPart.Abort()
		}
		if failDir != nil {
			_ = failDir.Close()
		}
	} else {
		releaseResources(ent, failPart, failDir, failSrc, failDirect)
	}
	e.enqueueEvent(ev)
	security := securityReason(reason)
	return func() {
		if security {
			kind := localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
			if reason == "token_rejected" {
				kind = localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED
			}
			if local, agentID, ok := e.local(); ok {
				e.reportEvent(local, agentID, kind, offerID, "")
			}
		}
		e.sendResult(ent, peer, offerID, "failed", reason, 0, security, msgID)
	}
}

// handleContent verifies and writes one inline content message.
func (e *Engine) handleContent(ev *localpb.Delivery) func() {
	offerID := ev.File.GetOfferId()
	content := ev.File.GetContent()

	ent := e.lookup(offerID)
	if ent == nil || !ent.incoming {
		return nil
	}
	// Reject a wrong token or length before taking opMu: no part write needs
	// to be serialized for these failures, and a publication already under way
	// keeps opMu.
	e.mu.Lock()
	if (ent.state == StateAccepted || ent.state == StateTransferring) && !ent.publishing {
		token := append([]byte(nil), ent.token...)
		size := ent.size
		if reason := inlineContentRejection(token, size, content); reason != "" {
			peer := ent.peer
			e.markProgressLocked(ent)
			e.transitionLocked(ent, StateTransferring, 0)
			e.mu.Unlock()
			return e.failContent(ent, offerID, peer, reason, false)
		}
	}
	e.mu.Unlock()
	ent.opMu.Lock()

	e.mu.Lock()
	if ent.state == StateCompleted {
		token := append([]byte(nil), ent.token...)
		size := ent.size
		sha := ent.sha256
		peer := ent.peer
		bytes := ent.bytes
		e.mu.Unlock()
		ent.opMu.Unlock()
		if contentMatches(content, token, size, sha) {
			// The answer is a new message, so the Broker's deduplication of the
			// original result does not stand in for it.
			return func() { e.sendResult(ent, peer, offerID, "completed", "", bytes, false, randomUUID()) }
		}
		// A used token with content that differs from the completed file is the
		// token_rejected row; the state stays completed and nothing is reported
		// twice.
		return func() { e.sendResult(ent, peer, offerID, "failed", "token_rejected", 0, true, randomUUID()) }
	}
	if ent.state != StateAccepted && ent.state != StateTransferring {
		e.mu.Unlock()
		ent.opMu.Unlock()
		return nil
	}
	token := append([]byte(nil), ent.token...)
	part := ent.part
	size := ent.size
	sha := ent.sha256
	peer := ent.peer
	e.markProgressLocked(ent)
	e.transitionLocked(ent, StateTransferring, 0)
	e.mu.Unlock()

	fail := func(reason string) func() {
		return e.failContent(ent, offerID, peer, reason, true)
	}

	if reason := inlineContentRejection(token, size, content); reason != "" {
		return fail(reason)
	}
	if part == nil {
		return fail("write_failed")
	}
	if err := part.WriteAt(0, content.GetRaw()); err != nil {
		switch {
		case errors.Is(err, ErrSizeMismatch):
			return fail("size_mismatch")
		case errors.Is(err, ErrNoSpace):
			return fail("no_space")
		default:
			return fail("write_failed")
		}
	}
	e.mu.Lock()
	if e.closed || ent.state.terminal() || ent.publishing {
		// A cancel or a result ended the transfer while the bytes were written;
		// the path that ended it frees the part.
		e.mu.Unlock()
		ent.opMu.Unlock()
		return nil
	}
	// Publication has begun; from here the outcome is received.
	ent.publishing = true
	ent.pubDone = make(chan struct{})
	e.mu.Unlock()
	localPath, err := part.Finish(sha)
	if err != nil {
		switch {
		case errors.Is(err, ErrChecksumMismatch):
			return fail("checksum_mismatch")
		case errors.Is(err, ErrSizeMismatch):
			return fail("size_mismatch")
		default:
			return fail("write_failed")
		}
	}

	e.mu.Lock()
	if ent.state.terminal() {
		// Another path ended the transfer while the file published; report
		// nothing twice.
		dir := ent.dir
		ent.dir = nil
		e.mu.Unlock()
		ent.opMu.Unlock()
		if dir != nil {
			_ = dir.Close()
		}
		return nil
	}
	if e.closed {
		// Close lets the publication finish: the record ends completed and the
		// sender gets that result within the closing bound, unless it passed first.
		timedOut := ent.pubTimedOut
		closeCtx := e.closeCtx
		receiveDir := ""
		if ent.localInfo != nil {
			receiveDir = ent.localInfo.ReceiveDir
		}
		ent.part = nil
		dir := ent.dir
		ent.dir = nil
		ent.localPath = localPath
		ent.bytes = size
		ent.localInfo = &LocalInfo{ReceiveDir: receiveDir, Path: localPath, Mode: 0o600, Checked: true}
		ent.state = StateCompleted
		ent.ended = e.clock.now()
		ent.publishing = false
		if ent.resultMsgID == "" {
			ent.resultMsgID = randomUUID()
		}
		msgID := ent.resultMsgID
		peer := ent.peer
		done := ent.pubDone
		ent.pubDone = nil
		e.mu.Unlock()
		ent.opMu.Unlock()
		if dir != nil {
			_ = dir.Close()
		}
		if !timedOut && closeCtx != nil {
			fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed", Bytes: uint64(size)}}}
			if err := e.sendFileMessage(closeCtx, peer, fm, msgID); err != nil {
				e.log.Warn("adapter: sending the closing completed result failed", "offer_id", offerID, "error", err)
			}
		}
		if done != nil {
			close(done)
		}
		return nil
	}
	receiveDir := ""
	if ent.localInfo != nil {
		receiveDir = ent.localInfo.ReceiveDir
	}
	ent.part = nil
	dir := ent.dir
	ent.dir = nil
	ent.localPath = localPath
	ent.bytes = size
	ent.localInfo = &LocalInfo{ReceiveDir: receiveDir, Path: localPath, Mode: 0o600, Checked: true}
	ent.resultMsgID = randomUUID()
	msgID := ent.resultMsgID
	ent.publishing = false
	if ent.pubDone != nil {
		close(ent.pubDone)
		ent.pubDone = nil
	}
	ent.publishAnswer = &publishAnswer{peer: peer, offerID: offerID, msgID: msgID, bytes: size}
	event := e.endLocked(ent, StateCompleted, KindReceived)
	e.mu.Unlock()
	ent.opMu.Unlock()
	if dir != nil {
		_ = dir.Close()
	}
	e.enqueueEvent(event)
	return func() { e.flushPublishReply(ent) }
}

// flushPublishReply sends a publication's completed answer once the delivery is
// reported, unless Close took the answer over. The first attempt takes no
// bound of its own; an answer still in flight at closing ends at the closing
// bound, which cancels the answer's context.
func (e *Engine) flushPublishReply(ent *entry) {
	e.mu.Lock()
	answer := ent.publishAnswer
	ent.publishAnswer = nil
	closing := e.closed
	closeCtx := e.closeCtx
	e.mu.Unlock()
	if answer == nil {
		return
	}
	ctx := e.answerCtx
	if closing && closeCtx != nil {
		ctx = closeCtx
	}
	fm := &localpb.FileMessage{OfferId: answer.offerID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed", Bytes: uint64(answer.bytes)}}}
	if err := e.sendFileMessage(ctx, answer.peer, fm, answer.msgID); err != nil {
		e.log.Warn("adapter: sending the completed result failed", "offer_id", answer.offerID, "error", err)
		e.startResend(e.resultResend(ent, fm, answer.msgID), err)
	}
}

// contentMatches reports whether a repeated content message carries the issued
// token and the completed file's size and SHA-256.
func contentMatches(c *localpb.FileContent, token []byte, size int64, sha256hex string) bool {
	if len(token) != 32 || subtle.ConstantTimeCompare(token, c.GetToken()) != 1 {
		return false
	}
	raw := c.GetRaw()
	if int64(len(raw)) != size {
		return false
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]) == sha256hex
}

// handleResult acts on a result the other side sent.
func (e *Engine) handleResult(ev *localpb.Delivery) func() {
	offerID := ev.File.GetOfferId()
	res := ev.File.GetResult()

	ent := e.lookup(offerID)
	if ent == nil {
		return nil
	}

	e.mu.Lock()
	if ent.state.terminal() || (ent.incoming && ent.publishing) {
		// A result cannot change a transfer whose file is being published.
		e.mu.Unlock()
		return nil
	}
	var part *Part
	var dir *ReceiveDir
	var src *Source
	var direct *directState
	var event *Event
	var resend *localpb.FileMessage
	var resendMsgID, resendPeer string
	switch res.GetOutcome() {
	case "completed":
		if ent.incoming {
			// Only the receiver sends a completed result.
			e.mu.Unlock()
			return nil
		}
		ent.bytes = int64(res.GetBytes())
		if testResendInline() && ent.contentMsg != nil {
			resend, resendMsgID, resendPeer = ent.contentMsg, ent.contentMsgID, ent.peer
		}
		event = e.endLocked(ent, StateCompleted, KindCompleted)
		part, dir, src, direct = takeResourcesLocked(ent)
	case "failed":
		event = e.failLocked(ent, res.GetReason(), KindFailed)
		part, dir, src, direct = takeResourcesLocked(ent)
	case "cancelled":
		ent.reason = "cancelled"
		event = e.endLocked(ent, StateCancelled, KindCancelled)
		part, dir, src, direct = takeResourcesLocked(ent)
	case "expired":
		ent.reason = "expired"
		event = e.endLocked(ent, StateExpired, KindExpired)
		part, dir, src, direct = takeResourcesLocked(ent)
	}
	e.mu.Unlock()

	// releaseResources waits for an in-flight write to finish, then frees the
	// part file and the source, so a result and a write never race.
	releaseResources(ent, part, dir, src, direct)
	e.enqueueEvent(event)
	if resend != nil {
		e.sendHookContent(resendPeer, resend, resendMsgID)
	}
	return nil
}

// sendHookContent sends the test hook's repeated content in the background with
// a bound, so a stuck send never holds the delivery or the agent's close.
func (e *Engine) sendHookContent(peer string, fm *localpb.FileMessage, msgID string) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.bg.Add(1)
	e.mu.Unlock()
	go func() {
		defer e.bg.Done()
		ctx, cancel := context.WithTimeout(e.ctx, closingBound)
		defer cancel()
		if err := e.sendFileMessage(ctx, peer, fm, msgID); err != nil {
			e.log.Warn("adapter: sending the test hook's repeated content failed", "error", err)
		}
	}()
}

// CancelTransfer cancels one transfer and tells the other side.
func (e *Engine) CancelTransfer(ctx context.Context, offerID string) error {
	e.mu.Lock()
	ent := e.entries[offerID]
	if ent == nil {
		e.mu.Unlock()
		return &Error{Code: "not_found", Text: "no transfer " + offerID}
	}
	if ent.deciding {
		state := ent.state
		e.mu.Unlock()
		return &Error{Code: "invalid_argument", Text: fmt.Sprintf("transfer %s is %s, not waiting for a decision", offerID, state)}
	}
	if ent.state.terminal() {
		e.mu.Unlock()
		return nil
	}
	incoming := ent.incoming
	e.mu.Unlock()

	// An outgoing cancel orders behind an offer send in flight, so a cancelled
	// result never reaches the Broker before the offer it cancels.
	if !incoming {
		ent.sendMu.Lock()
	}

	e.mu.Lock()
	if ent.state.terminal() {
		e.mu.Unlock()
		if !incoming {
			ent.sendMu.Unlock()
		}
		return nil
	}
	if ent.deciding {
		state := ent.state
		e.mu.Unlock()
		if !incoming {
			ent.sendMu.Unlock()
		}
		return &Error{Code: "invalid_argument", Text: fmt.Sprintf("transfer %s is %s, not waiting for a decision", offerID, state)}
	}
	if incoming && ent.publishing {
		// The file is being published; it ends received rather than cancelled.
		e.mu.Unlock()
		return nil
	}
	sendResult := ent.state != StateHashing || ent.offerSent
	directOutcome := incoming && (ent.pathWon == "direct" || ent.directAckSent)
	directWait := ent.directAckDone
	peer := ent.peer
	ent.reason = "cancelled"
	ent.resultMsgID = randomUUID()
	msgID := ent.resultMsgID
	ev := e.endLocked(ent, StateCancelled, KindCancelled)
	part, dir, src, direct := takeResourcesLocked(ent)
	e.mu.Unlock()
	if !incoming {
		ent.sendMu.Unlock()
	}

	releaseResources(ent, part, dir, src, nil)
	directOutcome = e.directOutcomeAfterAck(ent, incoming, directWait, directOutcome)
	if directOutcome {
		sendDirectOutcome(direct, "cancelled", "cancelled", 0)
	}
	e.enqueueEvent(ev)
	if !sendResult {
		closeDirectState(direct)
		return nil
	}
	fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "cancelled", Reason: "cancelled"}}}
	err := e.sendFileMessage(ctx, peer, fm, msgID)
	closeDirectState(direct)
	if err != nil {
		e.log.Warn("adapter: sending a file cancel failed", "offer_id", offerID, "error", err)
		e.startResend(e.resultResend(ent, fm, msgID), err)
	}
	return nil
}

// sendResult sends one result message and retries it after a retryable failure
// until the resume window ends.
func (e *Engine) sendResult(ent *entry, peer, offerID, outcome, reason string, bytes int64, warning bool, msgID string) {
	if msgID == "" {
		msgID = randomUUID()
	}
	fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{
		Outcome:         outcome,
		Reason:          reason,
		Bytes:           uint64(bytes),
		SecurityWarning: warning,
	}}}
	if err := e.sendFileMessage(e.ctx, peer, fm, msgID); err != nil {
		e.log.Warn("adapter: sending a file result failed", "offer_id", offerID, "outcome", outcome, "error", err)
		e.startResend(e.resultResend(ent, fm, msgID), err)
	}
}
