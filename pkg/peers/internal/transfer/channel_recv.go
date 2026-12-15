package transfer

import (
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// recvContext is what one receiver connection needs from its transfer.
type recvContext struct {
	offerID    string
	size       uint64
	sha256     string
	token      []byte
	privateKey *ecdh.PrivateKey
	senderKey  []byte
}

// startChannelRecv starts the receiver's channel work for an accepted transfer.
func (e *Engine) startChannelRecv(ent *entry) {
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		return
	}
	if ent.lifeDone == nil {
		ent.lifeDone = make(chan struct{})
	}
	e.bg.Add(1)
	e.mu.Unlock()
	go func() {
		defer e.bg.Done()
		e.runChannelRecv(ent)
	}()
}

// runChannelRecv opens the receiver's streams until the transfer ends.
func (e *Engine) runChannelRecv(ent *entry) {
	backoff := 0
	for {
		if !e.channelLive(ent) {
			return
		}
		if backoff > 0 {
			if !e.waitChannel(ent, resendDelay(backoff-1)) {
				return
			}
		}
		backoff++
		if e.channelRecvOnce(ent) != channelAgain {
			return
		}
	}
}

// channelRecvOnce runs one connection of the receiver's channel transfer.
func (e *Engine) channelRecvOnce(ent *entry) channelOutcome {
	local, agentID, ok := e.local()
	if !ok {
		return channelStop
	}
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		return channelStop
	}
	rc := recvContext{
		offerID:    ent.offerID,
		size:       uint64(ent.size),
		sha256:     ent.sha256,
		token:      append([]byte(nil), ent.token...),
		privateKey: ent.privateKey,
	}
	if ent.offer != nil {
		rc.senderKey = ent.offer.GetKey()
	}
	peer := ent.peer
	e.mu.Unlock()

	ctx, cancel := context.WithCancel(e.ctx)
	conn, err := e.openChannelConn(ctx, cancel, local, agentID, rc.offerID, peer, "receiver")
	if err != nil {
		cancel()
		return e.channelRecvEnded(ent, err)
	}
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		conn.stopDirect()
		cancel()
		return channelStop
	}
	ent.conn = conn
	ent.session = nil
	e.armStallLocked(ent)
	e.mu.Unlock()

	var session *sealSession
	for {
		raw, err := conn.recvRecord()
		if err != nil {
			if errors.Is(err, errRecordTooLarge) {
				return e.recvFail(ent, conn, "protocol_error", 0, session)
			}
			return e.channelRecvEnded(ent, err)
		}
		rec, err := unmarshalRecord(raw)
		if err != nil {
			return e.recvFail(ent, conn, "protocol_error", 0, session)
		}
		switch {
		case rec.GetAbort() != nil:
			abort := rec.GetAbort()
			sentReady := session != nil || conn.readySent
			if sentReady {
				// After the keys exist a clear Abort may not travel.
				return e.recvFail(ent, conn, "protocol_error", 0, session)
			}
			if !clearAbortReason(abort.GetReason()) || len(abort.GetDetail()) > MaxDetailBytes {
				return e.recvFail(ent, conn, "protocol_error", 0, nil)
			}
			e.abortEnd(ent, abort.GetReason())
			return channelStop
		case rec.GetStart() != nil:
			if session != nil {
				return e.recvFail(ent, conn, "protocol_error", 0, session)
			}
			outcome, s := e.handleStart(ent, conn, rc, rec.GetStart())
			if outcome != channelContinue {
				return outcome
			}
			if s == nil {
				e.endChannelConn(ent)
				return channelStop
			}
			session = s
		case rec.GetSealed() != nil:
			if session == nil {
				return e.recvFail(ent, conn, "protocol_error", 0, nil)
			}
			body, err := session.openSealed(rec.GetSealed())
			if err != nil {
				if errors.Is(err, errSealedBodyMalformed) {
					return e.recvFail(ent, conn, "protocol_error", 0, session)
				}
				return e.recvFail(ent, conn, "checksum_mismatch", localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH, session)
			}
			if outcome := e.recvBody(ent, conn, session, body, rc); outcome != channelContinue {
				return outcome
			}
		default:
			return e.recvFail(ent, conn, "protocol_error", 0, session)
		}
	}
}

// handleStart checks one connection's Start, answers Ready and returns the
// connection's session.
func (e *Engine) handleStart(ent *entry, conn *channelConn, rc recvContext, start *localpb.TransferStart) (channelOutcome, *sealSession) {
	e.mu.Lock()
	completed := ent.state == StateCompleted
	peer, bytes := ent.peer, ent.bytes
	e.mu.Unlock()
	if completed {
		if len(rc.token) == 32 && subtle.ConstantTimeCompare(rc.token, start.GetToken()) == 1 {
			// The stored result goes out again; nothing is raised.
			e.sendResult(ent, peer, rc.offerID, "completed", "", bytes, false, randomUUID())
			e.endChannelConn(ent)
			return channelStop, nil
		}
		e.endChannelConn(ent)
		return channelStop, nil
	}
	if start.GetOfferId() != rc.offerID {
		return e.recvFail(ent, conn, "protocol_error", 0, nil), nil
	}
	if len(rc.token) != 32 || subtle.ConstantTimeCompare(rc.token, start.GetToken()) != 1 {
		return e.recvFail(ent, conn, "token_rejected", localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED, nil), nil
	}
	if len(start.GetNonce()) != startNonceBytes || len(rc.senderKey) != sealKeyBytes || rc.privateKey == nil {
		return e.recvFail(ent, conn, "protocol_error", 0, nil), nil
	}
	secret, err := agreeSecret(rc.privateKey, rc.senderKey)
	if err != nil {
		return e.recvFail(ent, conn, "protocol_error", 0, nil), nil
	}
	readyNonce := make([]byte, startNonceBytes)
	if _, err := rand.Read(readyNonce); err != nil {
		return e.recvFail(ent, conn, "protocol_error", 0, nil), nil
	}
	session, err := newSealSession(secret, rc.offerID, start.GetNonce(), readyNonce, false)
	if err != nil {
		return e.recvFail(ent, conn, "protocol_error", 0, nil), nil
	}

	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		e.endChannelConn(ent)
		return channelStop, nil
	}
	if ent.pathWon == "direct" {
		e.mu.Unlock()
		e.endChannelConn(ent)
		return channelStop, nil
	}
	ent.pathWon = "sealed"
	var direct *directState
	if ent.direct != nil {
		direct = ent.direct
		ent.direct = nil
	}
	part := ent.part
	e.mu.Unlock()
	closeDirectState(direct)
	if part == nil {
		// No Ready was sent on this connection, so the Abort must be clear and
		// may carry only protocol_error.
		return e.recvFail(ent, conn, "protocol_error", 0, nil), nil
	}
	ent.opMu.Lock()
	verified := uint64(part.Verified())
	ent.opMu.Unlock()
	resumeBody, err := conn.sealRaw(session, &localpb.SealedBody{Body: &localpb.SealedBody_Resume{Resume: &localpb.TransferResume{Offset: verified}}})
	if err != nil {
		return e.recvFail(ent, conn, "protocol_error", 0, nil), nil
	}
	readyRecord, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Ready{Ready: &localpb.TransferReady{
		Nonce:  readyNonce,
		Resume: resumeBody,
	}}})
	if err != nil {
		return e.recvFail(ent, conn, "protocol_error", 0, nil), nil
	}
	if err := conn.sendRecord(readyRecord); err != nil {
		return e.channelRecvEnded(ent, conn.status(err)), nil
	}
	e.mu.Lock()
	conn.readySent = true
	e.mu.Unlock()

	e.mu.Lock()
	if ent.conn != conn {
		e.mu.Unlock()
		return channelStop, nil
	}
	if ent.state == StateAccepted {
		e.transitionLocked(ent, StateTransferring, 0)
	}
	ent.session = session
	ent.verified = verified
	conn.lastAck = verified
	e.armAckTimerLocked(ent, conn)
	e.mu.Unlock()
	if conn.direct != nil {
		if err := e.directReportProgress(ent, conn, verified, true); err != nil {
			e.endChannelConn(ent)
			return e.directProgressEnded(ent, conn, err), nil
		}
	}
	return channelContinue, session
}

// afterDirectData runs after a direct-transport receiver has written and
// reported one data block. Tests set it to pause or drop the socket.
var afterDirectData func(conn *channelConn, offset uint64)

// recvBody applies one authenticated body the sender sent.
func (e *Engine) recvBody(ent *entry, conn *channelConn, session *sealSession, body *localpb.SealedBody, rc recvContext) channelOutcome {
	switch {
	case body.GetData() != nil:
		data := body.GetData()
		n := len(data.GetData())
		e.mu.Lock()
		part := ent.part
		e.mu.Unlock()
		if part == nil {
			return e.recvFail(ent, conn, "write_failed", 0, session)
		}
		// The offset is checked before the record's length, so a body wrong in
		// both ends checksum_mismatch.
		ent.opMu.Lock()
		verified := uint64(part.Verified())
		ent.opMu.Unlock()
		if data.GetOffset() != verified {
			return e.recvFail(ent, conn, "checksum_mismatch", localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH, session)
		}
		if reason := dataRecordReason(data.GetOffset(), n, rc.size); reason != "" {
			return e.recvFail(ent, conn, reason, reportKindOf(reason), session)
		}
		ent.opMu.Lock()
		err := part.WriteAt(int64(data.GetOffset()), data.GetData())
		ent.opMu.Unlock()
		if err != nil {
			switch {
			case errors.Is(err, ErrSizeMismatch):
				return e.recvFail(ent, conn, "size_mismatch", 0, session)
			case errors.Is(err, ErrNoSpace):
				return e.recvFail(ent, conn, "no_space", 0, session)
			default:
				return e.recvFail(ent, conn, "write_failed", 0, session)
			}
		}
		end := data.GetOffset() + uint64(n)
		e.mu.Lock()
		if ent.conn != conn {
			e.mu.Unlock()
			return channelStop
		}
		ent.verified = end
		e.markProgressLocked(ent)
		needAck := end-conn.lastAck >= ackBytes
		e.mu.Unlock()
		if conn.direct != nil {
			if err := e.directReportProgress(ent, conn, end, false); err != nil {
				e.endChannelConn(ent)
				return e.directProgressEnded(ent, conn, err)
			}
			if testDirectTransportDropAfter(end) {
				e.endChannelConn(ent)
				return channelAgain
			}
			if hook := afterDirectData; hook != nil {
				hook(conn, end)
			}
			testDirectTransportPause(end)
		}
		if needAck {
			if err := e.sendAck(ent, conn, session, end); err != nil {
				return e.channelRecvEnded(ent, err)
			}
		}
		return channelContinue
	case body.GetEnd() != nil:
		return e.recvEnd(ent, conn, session, rc)
	case body.GetAbort() != nil:
		if !sealedAbortReason(body.GetAbort().GetReason()) {
			return e.recvFail(ent, conn, "protocol_error", 0, session)
		}
		e.abortEnd(ent, body.GetAbort().GetReason())
		return channelStop
	default:
		return e.recvFail(ent, conn, "protocol_error", 0, session)
	}
}

// recvEnd runs the end check and publishes the received file.
func (e *Engine) recvEnd(ent *entry, conn *channelConn, session *sealSession, rc recvContext) channelOutcome {
	e.mu.Lock()
	part := ent.part
	verified := ent.verified
	lastAck := conn.lastAck
	e.mu.Unlock()
	if part == nil {
		return e.recvFail(ent, conn, "write_failed", 0, session)
	}
	if verified != rc.size {
		return e.recvFail(ent, conn, "size_mismatch", 0, session)
	}
	if verified > lastAck {
		if err := e.sendAck(ent, conn, session, verified); err != nil {
			return e.channelRecvEnded(ent, err)
		}
	}
	if conn.direct != nil {
		if err := e.directReportProgress(ent, conn, verified, true); err != nil {
			e.endChannelConn(ent)
			return e.directProgressEnded(ent, conn, err)
		}
	}
	e.mu.Lock()
	if e.closed || ent.state.terminal() || ent.publishing {
		e.mu.Unlock()
		return channelStop
	}
	// Close waits for a publication in progress instead of aborting its part file.
	ent.publishing = true
	ent.pubDone = make(chan struct{})
	e.mu.Unlock()
	clearPublishing := func() {
		e.mu.Lock()
		if ent.publishing {
			ent.publishing = false
			if ent.pubDone != nil {
				close(ent.pubDone)
				ent.pubDone = nil
			}
		}
		e.mu.Unlock()
	}
	ent.opMu.Lock()
	localPath, err := part.Finish(rc.sha256)
	ent.opMu.Unlock()
	if err != nil {
		clearPublishing()
		switch {
		case errors.Is(err, ErrChecksumMismatch):
			return e.recvFail(ent, conn, "checksum_mismatch", localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH, session)
		case errors.Is(err, ErrSizeMismatch):
			return e.recvFail(ent, conn, "size_mismatch", 0, session)
		case errors.Is(err, ErrNoSpace):
			return e.recvFail(ent, conn, "no_space", 0, session)
		default:
			return e.recvFail(ent, conn, "write_failed", 0, session)
		}
	}

	if conn.direct != nil {
		testDirectTransportCompleted()
	}
	_ = conn.sealAndSend(session, &localpb.SealedBody{Body: &localpb.SealedBody_Done{Done: &localpb.TransferDone{}}})

	e.mu.Lock()
	receiveDir := ""
	if ent.localInfo != nil {
		receiveDir = ent.localInfo.ReceiveDir
	}
	ent.part = nil
	dir := ent.dir
	ent.dir = nil
	ent.localPath = localPath
	ent.bytes = int64(rc.size)
	ent.localInfo = &LocalInfo{ReceiveDir: receiveDir, Path: localPath, Mode: 0o600, Checked: true}
	ent.publishing = false
	if ent.pubDone != nil {
		close(ent.pubDone)
		ent.pubDone = nil
	}
	if e.closed || ent.state.terminal() {
		timedOut := ent.pubTimedOut
		closeCtx := e.closeCtx
		ent.state = StateCompleted
		if ent.ended.IsZero() {
			ent.ended = e.clock.now()
		}
		msgID := randomUUID()
		ent.resultMsgID = msgID
		peer := ent.peer
		e.mu.Unlock()
		if dir != nil {
			_ = dir.Close()
		}
		if !timedOut && closeCtx != nil {
			fm := &localpb.FileMessage{OfferId: rc.offerID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed", Bytes: rc.size}}}
			if err := e.sendFileMessage(closeCtx, peer, fm, msgID); err != nil {
				e.log.Warn("adapter: sending the closing completed result failed", "offer_id", rc.offerID, "error", err)
			}
		}
		return channelStop
	}
	msgID := randomUUID()
	ent.resultMsgID = msgID
	peer := ent.peer
	ev := e.endLocked(ent, StateCompleted, KindReceived)
	e.mu.Unlock()
	if dir != nil {
		_ = dir.Close()
	}
	e.enqueueEvent(ev)
	e.sendResult(ent, peer, rc.offerID, "completed", "", int64(rc.size), false, msgID)
	return channelStop
}

// sendAck sends one Ack body and records the acknowledged offset.
func (e *Engine) sendAck(ent *entry, conn *channelConn, session *sealSession, off uint64) error {
	conn.ackMu.Lock()
	defer conn.ackMu.Unlock()
	e.mu.Lock()
	if off <= conn.lastAck {
		e.mu.Unlock()
		return nil
	}
	e.mu.Unlock()
	if err := conn.sealAndSend(session, &localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: off}}}); err != nil {
		return err
	}
	e.mu.Lock()
	if off > conn.lastAck {
		conn.lastAck = off
	}
	if ent != nil && ent.conn == conn && !ent.state.terminal() && !e.closed {
		e.armAckTimerLocked(ent, conn)
	}
	e.mu.Unlock()
	return nil
}

// armAckTimerLocked schedules the next Ack check on an open connection; the
// caller holds e.mu.
func (e *Engine) armAckTimerLocked(ent *entry, c *channelConn) {
	if c != ent.conn {
		return
	}
	if c.ackTimer != nil {
		c.ackTimer.stop()
	}
	c.ackTimer = e.clock.afterFunc(ackInterval, func() { e.ackTick(ent, c) })
}

// ackTick acknowledges a risen verified offset and schedules the next check.
func (e *Engine) ackTick(ent *entry, c *channelConn) {
	e.mu.Lock()
	if e.closed || ent.state.terminal() || ent.conn != c {
		e.mu.Unlock()
		return
	}
	verified := ent.verified
	session := ent.session
	e.mu.Unlock()
	if session == nil {
		return
	}
	if err := e.sendAck(ent, c, session, verified); err != nil {
		return
	}
	e.mu.Lock()
	if ent.conn == c && !ent.state.terminal() && !e.closed {
		e.armAckTimerLocked(ent, c)
	}
	e.mu.Unlock()
}

// recvFail ends an incoming channel transfer failed with reason, deletes the
// part file, reports a security event when report is not zero, and tells the
// other side with a result.
func (e *Engine) recvFail(ent *entry, conn *channelConn, reason string, report localpb.AuditEventKind, session *sealSession) channelOutcome {
	if report == 0 {
		report = reportKindOf(reason)
	}
	e.mu.Lock()
	sentReady := conn.readySent
	e.mu.Unlock()
	if session != nil && sentReady {
		e.sendSealedAbort(conn, session, reason)
	} else {
		clearReason := reason
		if !clearAbortReason(clearReason) {
			// A clear Abort may carry only token_rejected or protocol_error.
			clearReason = "protocol_error"
		}
		e.sendClearAbort(conn, clearReason)
	}
	var part *Part
	var dir *ReceiveDir
	var src *Source
	var direct *directState
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		return channelStop
	}
	msgID := randomUUID()
	ent.resultMsgID = msgID
	peer, offerID := ent.peer, ent.offerID
	failed := e.failLocked(ent, reason, KindFailed)
	part, dir, src, direct = takeResourcesLocked(ent)
	e.mu.Unlock()
	releaseResources(ent, part, dir, src, direct)
	// Enqueue the report only after the part file is gone, so an observer of
	// the failed event never finds it still held.
	e.enqueueEvent(failed)
	if report != 0 {
		if local, agentID, ok := e.local(); ok {
			e.reportEvent(local, agentID, report, offerID, "")
		}
	}
	e.sendResult(ent, peer, offerID, "failed", reason, 0, securityReason(reason), msgID)
	return channelStop
}

// reportKindOf returns the security event a failure reason reports.
func reportKindOf(reason string) localpb.AuditEventKind {
	switch reason {
	case "token_rejected":
		return localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED
	case "checksum_mismatch", "size_mismatch":
		return localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH
	}
	return 0
}

// sendClearAbort sends an Abort in the clear, before the keys exist.
func (e *Engine) sendClearAbort(conn *channelConn, reason string) {
	record, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Abort{Abort: &localpb.TransferAbort{Reason: reason}}})
	if err != nil {
		return
	}
	_ = conn.sendRecord(record)
}

// sendSealedAbort sends an Abort body sealed under the connection's key.
func (e *Engine) sendSealedAbort(conn *channelConn, session *sealSession, reason string) {
	_ = conn.sealAndSend(session, &localpb.SealedBody{Body: &localpb.SealedBody_Abort{Abort: &localpb.TransferAbort{Reason: reason}}})
}

// channelRecvEnded maps a receiver's stream ending to the transfer's outcome.
func (e *Engine) channelRecvEnded(ent *entry, err error) channelOutcome {
	if e.ctx.Err() != nil {
		e.endChannelConn(ent)
		return channelStop
	}
	e.mu.Lock()
	stopped := e.closed || ent.state.terminal() || ent.pathWon == "direct"
	e.mu.Unlock()
	if stopped {
		e.endChannelConn(ent)
		return channelStop
	}
	switch classifyStreamEnd(err) {
	case streamCancelled:
		e.channelEnded(ent, StateCancelled, KindCancelled)
		return channelStop
	case streamExpired:
		e.channelEnded(ent, StateExpired, KindExpired)
		return channelStop
	case streamRefused:
		e.endChannelConn(ent)
		e.senderFail(ent, "connection_lost")
		return channelStop
	case streamInvalid:
		e.endChannelConn(ent)
		e.senderFail(ent, "protocol_error")
		return channelStop
	default:
		e.endChannelConn(ent)
		return channelAgain
	}
}

// acceptResendChannel retries one channel accept, which carries the receiver's
// key, and opens the receiving stream once an attempt succeeds.
func (e *Engine) acceptResendChannel(ent *entry, token, key []byte, msgID string) *sendAttempt {
	e.mu.Lock()
	var localDirect *localpb.LocalDirectCopy
	if ent.direct != nil && ent.direct.listener != nil {
		localDirect = &localpb.LocalDirectCopy{
			SocketPath: ent.direct.socketPath,
			Token:      append([]byte(nil), ent.direct.token...),
		}
	}
	e.mu.Unlock()
	fm := &localpb.FileMessage{OfferId: ent.offerID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token, Key: key, LocalDirectCopy: localDirect}}}
	return &sendAttempt{
		ent:   ent,
		peer:  ent.peer,
		fm:    fm,
		msgID: msgID,
		live:  func() bool { return ent.state == StateAccepted },
		bound: func() time.Time { return ent.expires },
		finish: func(stop resendStop) {
			if stop == resendOK {
				e.afterAcceptSent(ent)
				return
			}
			if stop == resendLive {
				return
			}
			e.mu.Lock()
			if e.closed || ent.state != StateAccepted {
				e.mu.Unlock()
				return
			}
			ent.reason = "expired"
			ev := e.endLocked(ent, StateExpired, KindExpired)
			part, dir, src, direct := takeResourcesLocked(ent)
			e.mu.Unlock()
			releaseResources(ent, part, dir, src, direct)
			e.enqueueEvent(ev)
		},
	}
}

// afterAcceptSent starts a channel transfer's receiving side once the accept's
// send succeeded, so the Broker holds the offer as accepted. When the receiver
// offered a direct copy, it also waits on its direct listener; whichever path
// establishes first wins.
func (e *Engine) afterAcceptSent(ent *entry) {
	e.mu.Lock()
	channel := ent.delivery == deliveryChannel
	direct := ent.direct != nil && ent.direct.listener != nil && ent.pathWon == ""
	e.mu.Unlock()
	if channel {
		e.startChannelRecv(ent)
		if direct {
			e.startDirectRecv(ent)
		}
	}
}
