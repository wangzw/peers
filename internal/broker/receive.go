package broker

import (
	"context"
	"time"

	"github.com/wangzw/peers/internal/broker/deliverpb"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// EvDeliver is the runtime log event recorded for every delivery request this
// Broker processes.
const EvDeliver = "deliver"

// EvDeliveryRefusedOffline is the runtime log event recorded instead of
// EvDeliver when broker.offline refused the request.
const EvDeliveryRefusedOffline = "delivery_refused_offline"

// register installs the kind-400 handler; it must run before the link starts so no request arrives unhandled.
func (d *delivery) register() {
	d.deps.Link.HandleRequest(link.FrameKind(deliverpb.KindDeliver), d.handleDeliver)
}

// handleDeliver processes one kind-400 delivery request and returns the kind-401
// result. The dedupe entry is completed in a deferred function so a panic
// cannot leave a duplicate waiting.
func (d *delivery) handleDeliver(ctx context.Context, peer peerID, f link.Frame) (reply link.Frame) {
	start := time.Now()

	req, decodeErr := decodeDeliverRequest(f)
	if decodeErr != nil {
		// A refusal at the decoding stage is a file event too.
		if member, offerID := fileFailureOf(f); member != "" {
			d.auditFileRefused(nil, &peer, nil, offerID, member)
		}
		d.logDeliver(peer, deliverRequest{}, resultLabel(errorRecord(decodeErr)), start)
		return encodeDeliverResult(decodeErr)
	}

	// Offline is checked after decoding and before the dedupe table, so a
	// refused message id can still be delivered after going online.
	if d.deps.Settings.Offline() {
		d.logDeliveryRefusedOffline(peer, req)
		return encodeDeliverResult(Errorf(localpb.ErrorCode_ERROR_CODE_BROKER_OFFLINE,
			"Broker %s is offline and refuses messages from other hosts", d.deps.Settings.LocalAlias()))
	}

	key := dedupeKey{Source: peer, MessageID: req.MessageID}

	// A recorded result answers a resend whatever the sender's visibility is
	// now, so the lookup runs before the roster check.
	if entry, ok := d.dedupe.lookup(key); ok {
		return d.answerHeld(ctx, peer, req, entry, start)
	}

	members := d.deps.Topics.RemoteMembers(peer)
	refsByName, senderFound, senderRefRequired := remoteSenderRoster(members, req.SenderName, req.SenderRef)
	if !senderFound {
		// A concurrent copy may have claimed the id; its result wins over this
		// rejection.
		if entry, ok := d.dedupe.lookup(key); ok {
			return d.answerHeld(ctx, peer, req, entry, start)
		}
		// The roster for this link may still be on its way; wait for it within
		// the sender's budget before deciding the sender is not a member.
		if d.deps.Roster != nil {
			refsByName, senderFound, senderRefRequired = d.awaitSender(ctx, peer, req, start)
			if !senderFound {
				if entry, ok := d.dedupe.lookup(key); ok {
					return d.answerHeld(ctx, peer, req, entry, start)
				}
			}
		}
		if !senderFound {
			res := errorRecord(notSent(localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE,
				"sender %s [%s] is not a member this link announced", req.SenderName, req.SenderRef))
			d.logDeliver(peer, req, resultLabel(res), start)
			return replyForResult(res)
		}
	}

	// Only a sender this link announced may hold a table entry: a peer that is
	// not a member cannot fill the table with ids that can never be delivered.
	entry, owner := d.dedupe.acquire(key)
	if !owner {
		return d.answerHeld(ctx, peer, req, entry, start)
	}

	// keepUntil must outlive the sender's budget even when dedupe_window is
	// shorter, and is measured on the dedupe table's clock, not the wall clock.
	settings := d.deps.Settings.Send()
	keepUntil := d.dedupe.now().Add(min(req.Remaining, settings.RequestTimeout))

	res := errorRecord(unknownResult("processing message %s did not finish", req.MessageID))
	done := false
	defer func() {
		if !done {
			if p := recover(); p != nil {
				d.logDeliver(peer, req, "panic", start)
			} else {
				d.logDeliver(peer, req, resultLabel(res), start)
			}
			reply = replyForResult(res)
		}
		d.dedupe.complete(entry, res, keepUntil)
	}()

	processCtx, cancelProcess := d.processContext(ctx)
	defer cancelProcess()
	res = d.processDeliver(processCtx, peer, req, refsByName, senderRefRequired, start)
	done = true
	d.logDeliver(peer, req, resultLabel(res), start)
	return replyForResult(res)
}

func (d *delivery) answerHeld(ctx context.Context, peer peerID, req deliverRequest, entry *dedupeEntry, start time.Time) link.Frame {
	res, ok := entry.wait(ctx)
	if !ok {
		res = errorRecord(unknownResult("the first copy of message %s is still being processed", req.MessageID))
	}
	d.logDeliver(peer, req, resultLabel(res), start)
	return replyForResult(res)
}

// awaitSender returns the member entries once the peer's roster has arrived on
// this link, or once the request's remaining budget has run out, whichever is
// first. A nil readiness channel means no link is established, so the check
// runs again at once.
func (d *delivery) awaitSender(ctx context.Context, peer peerID, req deliverRequest, start time.Time) (map[string]map[string]struct{}, bool, bool) {
	if ready := d.deps.Roster.RosterReady(peer); ready != nil {
		settings := d.deps.Settings.Send()
		timer := time.NewTimer(time.Until(start.Add(min(req.Remaining, settings.RequestTimeout))))
		select {
		case <-ready:
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
	}
	return remoteSenderRoster(d.deps.Topics.RemoteMembers(peer), req.SenderName, req.SenderRef)
}

func remoteSenderRoster(members []remoteMember, name, ref string) (map[string]map[string]struct{}, bool, bool) {
	refsByName := make(map[string]map[string]struct{}, len(members))
	found := false
	senderRefRequired := false
	for _, m := range members {
		// Only members whose publisher does not require a ref take part in the
		// uniqueness count.
		if !m.RefRequired {
			if refsByName[m.Name] == nil {
				refsByName[m.Name] = make(map[string]struct{})
			}
			refsByName[m.Name][m.Ref] = struct{}{}
		}
		if m.Name == name && m.Ref == ref {
			found = true
			senderRefRequired = m.RefRequired
		}
	}
	return refsByName, found, senderRefRequired
}

// processDeliver runs the checks and the inbox write for one owned delivery request, resolving the target among local Agents only: a received message is never forwarded to another link.
func (d *delivery) processDeliver(ctx context.Context, peer peerID, req deliverRequest, refsByName map[string]map[string]struct{}, senderRefRequired bool, start time.Time) *deliverpb.DeliverResult {
	alias, ok := d.deps.Peers.Alias(peer)
	if !ok {
		// Keep today's empty-alias handling for a peer that is not committed.
		alias = ""
	}
	addr := uniqueAddressFunc(d.deps.Brokers.Self())
	cands := localCandidates(d.deps.Agents.All(), func(a agentView) bool {
		return d.deps.Topics.VisibleRemote(a.ID, peer, req.SenderName, req.SenderRef)
	}, addr)

	var refusal nameOwnerRefusal
	idx, perr := pickTargetRecording(parsedAddress{Name: req.TargetName, Ref: req.TargetRef}, cands, localRefMatch, "on this Broker", &refusal)
	if perr != nil {
		if refusal.OwnerKnown {
			d.logDeliveryRefusedOwner(refusal.Name, refusal.OwnerUID, refusal.MatchedUIDs, peer.String())
		}
		return errorRecord(perr)
	}

	needRef := len(refsByName[req.SenderName]) != 1 || senderRefRequired
	sig, ok := FormatSender(req.SenderName, req.SenderRef, alias, needRef, [32]byte(peer))
	if !ok {
		return errorRecord(notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "sender name has no usable signature"))
	}

	// The sender checks the longest possible signature, but the receiver is the
	// last size check before the write; it must not be dropped as redundant. A
	// file message's own limits replace this check.
	if req.File == nil {
		if size := envelope.FrameSize(sig, req.Text); size > envelope.MaxFrameBytes {
			return errorRecord(notSent(localpb.ErrorCode_ERROR_CODE_TOO_LARGE,
				"message encodes to %d bytes with the receiver's signature; the limit is %d",
				size, envelope.MaxFrameBytes))
		}
	}

	settings := d.deps.Settings.Send()
	budget := min(req.Remaining, settings.RequestTimeout)
	if budget <= 0 {
		return errorRecord(notSent(localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, "no time left in the sender's budget"))
	}
	deadline := start.Add(budget)

	name := cands[idx].Label
	target, ok := d.deps.Agents.Lookup(cands[idx].ID)
	if !ok {
		return errorRecord(notSent(localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, "%s is no longer registered", name))
	}

	if req.File != nil {
		return d.processFileDeliver(ctx, peer, req, target, name, sig, deadline)
	}

	// The quota is taken once per message, after every check has passed and
	// before the write; the inbox retries below share this one token.
	if ok, retryAfter := d.inbound.take(peer, target.ID); !ok {
		secs := inboundRetrySeconds(retryAfter)
		unit := "seconds"
		if secs == 1 {
			unit = "second"
		}
		return errorRecord(notSent(localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			"%s is receiving too many messages from your Broker; try again in %d %s",
			target.Name, secs, unit))
	}

	switch d.writeInbox(ctx, deadline, target, sig, req.Text, req.MessageID) {
	case written:
		return deliveredRecord()
	case uncertain:
		return errorRecord(unknownResult("%s did not confirm the message; it may have been delivered", name))
	case gone:
		return errorRecord(notSent(localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, "%s is no longer registered", name))
	default:
		return errorRecord(notSent(localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, "%s did not accept the message", name))
	}
}

// processFileDeliver hands a file message to target after its checks, the
// (peer, target) quota and the offer table.
func (d *delivery) processFileDeliver(ctx context.Context, peer peerID, req deliverRequest, target agentView, name, sig string, deadline time.Time) *deliverpb.DeliverResult {
	now := d.now()
	file := req.File
	if accept := file.GetAccept(); accept != nil && accept.GetLocalDirectCopy() != nil {
		// A peer's accept never carries the local-only block.
		accept.LocalDirectCopy = nil
	}

	var failed string
	if offer := file.GetOffer(); offer != nil {
		// The peers_testenv hook skips only the offer check on offers this
		// Broker hands to its local agents; every other check stays.
		if !skipOfferCheckToLocalAgents() {
			failed = offerCheck(file, offerCheckContext{
				Fingerprint: peer.String(),
				URL:         req.FileURL,
				Filename:    req.FileFilename,
				MediaType:   req.FileMediaType,
				FromPeer:    true,
				SenderID:    req.SenderID,
				SenderRef:   req.SenderRef,
			})
		}
	} else {
		failed = kindCheck(file)
	}
	if failed != "" {
		d.auditFileRefused(nil, &peer, &target, file.GetOfferId(), failed)
		return errorRecord(notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "file message has an invalid %s", failed))
	}

	// The quota is taken after the checks and before the offer table changes, so
	// a refused message leaves neither a token spent on a malformed one nor an
	// entry admitted for one over quota.
	if ok, retryAfter := d.inbound.take(peer, target.ID); !ok {
		secs := inboundRetrySeconds(retryAfter)
		unit := "seconds"
		if secs == 1 {
			unit = "second"
		}
		return errorRecord(notSent(localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			"%s is receiving too many messages from your Broker; try again in %d %s",
			target.Name, secs, unit))
	}

	abort, cancel, finish, ferr := d.prepareIncomingFile(peer, req, target, now)
	if ferr != nil {
		if ferr.err == nil || ferr.err.Code != localpb.ErrorCode_ERROR_CODE_BUSY {
			d.auditFileRefused(nil, &peer, &target, file.GetOfferId(), ferr.Member)
		}
		return errorRecord(ferr.err)
	}

	msg := fileHandoffMessage{
		Sig:                 sig,
		MessageID:           req.MessageID,
		File:                file,
		SenderUniqueAddress: FormatUniqueFull(req.SenderName, req.SenderRef, [32]byte(peer)),
		SenderFingerprint:   [32]byte(peer),
		SenderID:            req.SenderID,
	}
	switch d.writeFileInbox(ctx, deadline, target, msg) {
	case written:
		if finish != nil {
			finish()
		}
		return deliveredRecord()
	case uncertain:
		if finish != nil {
			finish()
		}
		return errorRecord(unknownResult("%s did not confirm the message; it may have been delivered", name))
	case gone:
		if cancel != nil {
			cancel()
		}
		return errorRecord(notSent(localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, "%s is no longer registered", name))
	default:
		if abort != nil {
			abort()
		}
		return errorRecord(notSent(localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, "%s did not accept the message", name))
	}
}

// fileApplyError names the failed member and the error a refused file message
// carries.
type fileApplyError struct {
	Member string
	err    *Error
}

// prepareIncomingFile runs the offer table work for a peer's file message. An
// offer is admitted and its abort discards the entry when the hand-off fails
// definitely; an answer moves its entry at the start, its abort restores the
// previous state, and its cancel ends the transfer as cancelled when the target
// is gone.
func (d *delivery) prepareIncomingFile(peer peerID, req deliverRequest, target agentView, now time.Time) (abort, cancel, finish func(), ferr *fileApplyError) {
	if d.deps.Offers == nil {
		return nil, nil, nil, &fileApplyError{Member: "offer", err: notSent(localpb.ErrorCode_ERROR_CODE_INTERNAL, "the offer table is not wired")}
	}
	file := req.File
	if offer := file.GetOffer(); offer != nil {
		key := offerKey{
			side:    offerSide(peer.String()),
			sender:  peerSenderIdentity(req),
			offerID: file.GetOfferId(),
			dir:     incoming,
		}
		entry := offerEntry{
			key:          key,
			local:        AgentID(target.ID),
			localAddress: target.Address,
			accountKey:   d.accountKey(target.UID),
			other:        FormatUniqueFull(req.SenderName, req.SenderRef, [32]byte(peer)),
			delivery:     offer.GetDelivery(),
			size:         offer.GetSize(),
			name:         offer.GetName(),
			mediaType:    offer.GetMediaType(),
			state:        offerStateOffered,
			offeredAt:    now,
			offersUntil:  d.deps.Offers.offeredUntil(now, offer.GetExpiresInMs()),
			messageID:    req.MessageID,
		}
		if aerr := d.deps.Offers.admit(entry, now); aerr != nil {
			if ce := offerCapOf(aerr); ce != nil {
				return nil, nil, nil, &fileApplyError{err: receivingCapError(ce.cap, target.Name)}
			}
			return nil, nil, nil, &fileApplyError{Member: "offer_id", err: notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "offer id %s is already held", file.GetOfferId())}
		}
		discard := func() { d.deps.Offers.discard(key, d.now()) }
		return discard, discard, nil, nil
	}

	other := FormatUniqueFull(req.SenderName, req.SenderRef, [32]byte(peer))
	kind := answerKindName(file)
	if d.deps.Offers.resumableAnswer(AgentID(target.ID), file.GetOfferId(), other, req.MessageID, kind) {
		return nil, nil, nil, nil
	}
	pre, paired, finishRec, member := d.deps.Offers.prepareAnswer(AgentID(target.ID), file.GetOfferId(), other, file, false, req.MessageID, now)
	if member != "" {
		return nil, nil, nil, &fileApplyError{Member: member, err: notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "offer %s does not accept this message", file.GetOfferId())}
	}
	if pre != nil {
		abort = func() { d.deps.Offers.revoke(pre, paired, req.MessageID, kind) }
		cancel = func() {
			if f := d.deps.Offers.cancelAnswer(pre, paired, req.MessageID, kind, d.now()); f != nil {
				d.deps.Offers.logFinished(*f)
			}
		}
	}
	if finishRec != nil {
		f := *finishRec
		finish = func() {
			d.deps.Offers.completeEnd(pre, paired)
			d.deps.Offers.logFinished(f)
		}
	}
	return abort, cancel, finish, nil
}

// peerSenderIdentity keys an incoming offer by the peer agent's name and the
// sender_id the offer carried.
func peerSenderIdentity(req deliverRequest) string {
	return req.SenderName + "\x00" + req.SenderID
}

func deliveredRecord() *deliverpb.DeliverResult {
	return &deliverpb.DeliverResult{Result: &deliverpb.DeliverResult_Delivered{Delivered: &deliverpb.Delivered{}}}
}

// errorRecord builds a failed result; the origin fingerprint is never put on the wire.
func errorRecord(e *Error) *deliverpb.DeliverResult {
	return &deliverpb.DeliverResult{Result: &deliverpb.DeliverResult_Error{Error: &localpb.ErrorDetail{
		Code:    e.Code,
		Message: e.Message,
	}}}
}

// replyForResult turns a recorded result into a kind-401 frame; an unreadable result becomes delivery_unknown, never success.
func replyForResult(res *deliverpb.DeliverResult) link.Frame {
	switch result := res.GetResult().(type) {
	case *deliverpb.DeliverResult_Delivered:
		return encodeDeliverResult(nil)
	case *deliverpb.DeliverResult_Error:
		if result.Error != nil {
			return encodeDeliverResult(&Error{Code: result.Error.GetCode(), Message: result.Error.GetMessage()})
		}
	}
	return encodeDeliverResult(unknownResult("the recorded result is unreadable"))
}

func resultLabel(res *deliverpb.DeliverResult) string {
	switch result := res.GetResult().(type) {
	case *deliverpb.DeliverResult_Delivered:
		return "delivered"
	case *deliverpb.DeliverResult_Error:
		return errorCodeName(result.Error.GetCode())
	default:
		return "unknown"
	}
}

func (d *delivery) logDeliveryRefusedOffline(peer peerID, req deliverRequest) {
	logger := d.logger()
	logger.Debug(EvDeliveryRefusedOffline,
		"message_id", req.MessageID,
		"sender", req.SenderName,
		"target", req.TargetName,
		"peer", peer.String(),
	)
}

func (d *delivery) logDeliver(peer peerID, req deliverRequest, result string, start time.Time) {
	logger := d.logger()
	attrs := []any{
		"message_id", req.MessageID,
		"sender", req.SenderName,
		"target", req.TargetName,
		"result", result,
		"elapsed_ms", time.Since(start).Milliseconds(),
		"peer", peer.String(),
	}
	if result == "panic" {
		logger.Error(EvDeliver, attrs...)
		return
	}
	logger.Info(EvDeliver, attrs...)
}
