package transfer

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	// ackBytes is how many bytes written since the last Ack make the receiver
	// send another.
	ackBytes = 4 << 20
	// ackInterval is how long the receiver waits after the last Ack or Ready
	// before acknowledging a risen offset.
	ackInterval = 10 * time.Second
)

// errNotOpened reports a Transfer stream whose first answer is not Opened.
var errNotOpened = errors.New("transfer: the Transfer stream was not opened")

// errProtocolRecord reports a record the other side may not send.
var errProtocolRecord = errors.New("transfer: the other side sent a record it may not send")

// channelConn is one open Transfer stream of a channel transfer, or the direct
// socketpair handed to its two adapters.
type channelConn struct {
	stream localpb.Local_TransferClient
	// direct holds the socketpair end when records travel directly between the
	// adapters; nil when they travel on the Transfer stream.
	direct *net.UnixConn
	// controlStop closes the direct control watcher; nil outside direct mode.
	controlStop     chan struct{}
	controlStopOnce sync.Once
	controlMu       sync.Mutex
	controlErr      error
	controlSet      bool
	controlNotify   chan struct{}
	// sendMu serializes the stream's sends, so the receiver's Ack timer and its
	// record loop never write at once.
	sendMu chan struct{}
	// ackMu serializes the comparison, update and send of acknowledged offsets,
	// so two Ack senders never repeat or regress an offset.
	ackMu              sync.Mutex
	cancel             context.CancelFunc
	opened             time.Time
	lastProgressReport time.Time
	// startAt is when this connection's Start went out; the Ack count's elapsed
	// term counts from it.
	startAt time.Time
	bytes   uint64
	acks    int
	lastAck uint64
	// endSent is true once this connection sent End, which a Done must follow.
	endSent bool
	// readySent is true once this connection answered Ready.
	readySent  bool
	lateReady  bool
	stallTimer timer
	readyTimer timer
	ackTimer   timer
}

// newChannelConn wraps one opened stream.
func newChannelConn(stream localpb.Local_TransferClient, cancel context.CancelFunc, opened time.Time) *channelConn {
	sendMu := make(chan struct{}, 1)
	sendMu <- struct{}{}
	return &channelConn{stream: stream, sendMu: sendMu, cancel: cancel, opened: opened, controlNotify: make(chan struct{})}
}

// send writes one message on the stream, one writer at a time.
func (c *channelConn) send(msg *localpb.TransferUp) error {
	<-c.sendMu
	defer func() { c.sendMu <- struct{}{} }()
	return c.stream.Send(msg)
}

// sendRecord writes one record on the stream or direct socket.
func (c *channelConn) sendRecord(record []byte) error {
	if c.direct != nil {
		<-c.sendMu
		defer func() { c.sendMu <- struct{}{} }()
		return c.writeDirectRecordLocked(record)
	}
	return c.send(&localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: record}})
}

// writeDirectRecordLocked writes one length-prefixed record to the direct
// socket; the caller holds sendMu.
func (c *channelConn) writeDirectRecordLocked(record []byte) error {
	if err := writeDirectFrame(c.direct, record); err != nil {
		if ctrl := c.awaitControlError(); ctrl != nil {
			return ctrl
		}
		return err
	}
	return nil
}

// recvRecord returns the next record's serialized bytes, from the direct socket
// when one is in use or from the Transfer stream otherwise.
func (c *channelConn) recvRecord() ([]byte, error) {
	if c.direct != nil {
		rec, err := readDirectFrame(c.direct)
		if err != nil {
			if errors.Is(err, errRecordTooLarge) {
				return nil, err
			}
			if ctrl := c.awaitControlError(); ctrl != nil {
				return nil, ctrl
			}
			return nil, err
		}
		return rec, nil
	}
	down, err := c.stream.Recv()
	if err != nil {
		return nil, err
	}
	return down.GetRecord(), nil
}

// awaitControlError returns the control stream's ending when it has one, or
// waits a short grace for an ending the Broker sent at the same time as the
// peer closed the direct socket.
func (c *channelConn) awaitControlError() error {
	c.controlMu.Lock()
	if c.controlSet {
		err := c.controlErr
		c.controlMu.Unlock()
		return err
	}
	notify := c.controlNotify
	c.controlMu.Unlock()
	select {
	case <-notify:
		return c.controlError()
	case <-c.controlStop:
		return nil
	case <-time.After(100 * time.Millisecond):
		return nil
	}
}

// status maps a local send failure to the stream's ending status.
func (c *channelConn) status(err error) error {
	if c.direct != nil {
		if ctrl := c.controlError(); ctrl != nil {
			return ctrl
		}
		return err
	}
	return streamStatus(c.stream, err)
}

// stopDirect closes the direct socket and stops its control watcher.
func (c *channelConn) stopDirect() {
	if c.controlStop != nil {
		c.controlStopOnce.Do(func() { close(c.controlStop) })
	}
	c.closeDirectSocket()
}

// sealAndSend seals one body and sends its record under the stream's send lock,
// so one session's counter order is the connection's send order.
func (c *channelConn) sealAndSend(s *sealSession, body *localpb.SealedBody) error {
	<-c.sendMu
	defer func() { c.sendMu <- struct{}{} }()
	_, record, err := s.seal(body)
	if err != nil {
		return err
	}
	if c.direct != nil {
		return c.writeDirectRecordLocked(record)
	}
	return c.stream.Send(&localpb.TransferUp{Msg: &localpb.TransferUp_Record{Record: record}})
}

// sealRaw seals one body and returns its ciphertext under the stream's send
// lock, for a body a later message carries rather than a record of its own.
func (c *channelConn) sealRaw(s *sealSession, body *localpb.SealedBody) ([]byte, error) {
	<-c.sendMu
	defer func() { c.sendMu <- struct{}{} }()
	return s.sealBody(body)
}

// streamEnd is how a Transfer stream ended.
type streamEnd int

const (
	// streamDropped is a connection that closed and is reopened.
	streamDropped streamEnd = iota
	// streamCancelled ends the transfer cancelled.
	streamCancelled
	// streamExpired ends the transfer expired.
	streamExpired
	// streamRefused fails the transfer with connection_lost.
	streamRefused
	// streamInvalid fails the transfer with protocol_error.
	streamInvalid
)

// classifyStreamEnd maps a stream's ending to the transfer's fate.
func classifyStreamEnd(err error) streamEnd {
	if err == nil {
		return streamDropped
	}
	if detail := errorDetailOf(err); detail != nil {
		switch detail.GetCode() {
		case localpb.ErrorCode_ERROR_CODE_REFUSED:
			return streamRefused
		case localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT:
			return streamInvalid
		case localpb.ErrorCode_ERROR_CODE_BUSY,
			localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
			localpb.ErrorCode_ERROR_CODE_CONNECTION_LOST:
			return streamDropped
		}
	}
	switch status.Code(err) {
	case codes.Canceled:
		return streamCancelled
	case codes.DeadlineExceeded:
		return streamExpired
	case codes.FailedPrecondition:
		return streamRefused
	case codes.InvalidArgument:
		return streamInvalid
	default:
		return streamDropped
	}
}

// channelOutcome says whether a channel attempt ends its transfer or reopens.
type channelOutcome int

const (
	// channelStop ends the channel work for this transfer.
	channelStop channelOutcome = iota
	// channelAgain reopens the stream after a dropped connection.
	channelAgain
	// channelContinue keeps handling records on the open connection.
	channelContinue
)

// channelLive reports whether a channel transfer still runs.
func (e *Engine) channelLive(ent *entry) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed || ent.state.terminal() || ent.pathWon == "direct" {
		return false
	}
	return ent.state == StateAccepted || ent.state == StateTransferring
}

// waitChannel waits d on the engine's clock, and reports false when the engine
// closed or the transfer ended first.
func (e *Engine) waitChannel(ent *entry, d time.Duration) bool {
	done := make(chan struct{})
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		return false
	}
	var tm timer
	tm = e.clock.afterFunc(d, func() {
		e.mu.Lock()
		if ent.channelTimer == tm {
			ent.channelTimer = nil
		}
		e.mu.Unlock()
		close(done)
	})
	ent.channelTimer = tm
	life := ent.lifeDone
	e.mu.Unlock()
	select {
	case <-done:
		return true
	case <-life:
		return false
	case <-e.ctx.Done():
		return false
	}
}

// endChannelConnLocked drops the entry's stream and its timers; the caller
// holds e.mu.
func (e *Engine) endChannelConnLocked(ent *entry) {
	c := ent.conn
	ent.conn = nil
	ent.session = nil
	if c == nil {
		return
	}
	e.stopConnTimersLocked(c)
	c.stopDirect()
	c.cancel()
}

// endChannelConn drops the entry's stream; it takes e.mu.
func (e *Engine) endChannelConn(ent *entry) {
	e.mu.Lock()
	e.endChannelConnLocked(ent)
	e.mu.Unlock()
}

// stopConnTimersLocked stops one connection's timers; the caller holds e.mu.
func (e *Engine) stopConnTimersLocked(c *channelConn) {
	if c.stallTimer != nil {
		c.stallTimer.stop()
		c.stallTimer = nil
	}
	if c.readyTimer != nil {
		c.readyTimer.stop()
		c.readyTimer = nil
	}
	if c.ackTimer != nil {
		c.ackTimer.stop()
		c.ackTimer = nil
	}
}

// armStallLocked schedules the open stream's stall bound from the later of the
// last verified progress and the stream's opening; the caller holds e.mu.
func (e *Engine) armStallLocked(ent *entry) {
	c := ent.conn
	if c == nil || ent.stallTimeout <= 0 {
		return
	}
	if c.stallTimer != nil {
		c.stallTimer.stop()
		c.stallTimer = nil
	}
	base := c.opened
	if ent.progress.After(base) {
		base = ent.progress
	}
	d := base.Add(ent.stallTimeout).Sub(e.clock.now())
	if d < 0 {
		d = 0
	}
	c.stallTimer = e.clock.afterFunc(d, func() { e.stallExpired(ent, c) })
}

// stallExpired ends a transfer whose open stream made no verified progress
// within files.stall_timeout.
func (e *Engine) stallExpired(ent *entry, c *channelConn) {
	e.mu.Lock()
	if e.closed || ent.state.terminal() || ent.conn != c || ent.publishing {
		e.mu.Unlock()
		return
	}
	e.mu.Unlock()
	e.senderFail(ent, "connection_lost")
}

// channelEnded ends a channel transfer as cancelled or expired after its stream
// said so, unless a result already gave it an outcome.
func (e *Engine) channelEnded(ent *entry, state State, kind EventKind) {
	var part *Part
	var dir *ReceiveDir
	var src *Source
	var direct *directState
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		return
	}
	if state == StateCancelled {
		ent.reason = "cancelled"
	} else {
		ent.reason = "expired"
	}
	ev := e.endLocked(ent, state, kind)
	part, dir, src, direct = takeResourcesLocked(ent)
	e.mu.Unlock()
	releaseResources(ent, part, dir, src, direct)
	e.enqueueEvent(ev)
}

// startChannelSend starts the sender's channel work for an accepted transfer.
func (e *Engine) startChannelSend(ent *entry) {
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
		e.runChannelSend(ent)
	}()
}

// runChannelSend opens the sender's streams until the transfer ends.
func (e *Engine) runChannelSend(ent *entry) {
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
		if e.channelSendOnce(ent) != channelAgain {
			return
		}
	}
}

// channelSendOnce runs one connection of the sender's channel transfer.
func (e *Engine) channelSendOnce(ent *entry) channelOutcome {
	local, agentID, ok := e.local()
	if !ok {
		return channelStop
	}
	e.mu.Lock()
	if e.closed || ent.state.terminal() || ent.awaitingResult {
		e.mu.Unlock()
		return channelStop
	}
	nextResumes := ent.resumes
	if ent.starts > 0 {
		nextResumes++
	}
	if nextResumes > MaxResumes {
		e.mu.Unlock()
		e.senderFail(ent, "connection_lost")
		return channelStop
	}
	offerID, peer := ent.offerID, ent.peer
	token := append([]byte(nil), ent.token...)
	secret := ent.secret
	size := uint64(ent.size)
	src := ent.source
	life := ent.lifeDone
	e.mu.Unlock()

	if src != nil {
		ent.opMu.Lock()
		unchanged := src.Unchanged()
		ent.opMu.Unlock()
		if unchanged != nil {
			e.senderFail(ent, "source_changed")
			return channelStop
		}
	}

	ctx, cancel := context.WithCancel(e.ctx)
	conn, err := e.openChannelConn(ctx, cancel, local, agentID, offerID, peer, "sender")
	if err != nil {
		cancel()
		return e.channelSendEnded(ent, err, nil)
	}
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		conn.stopDirect()
		cancel()
		return channelStop
	}
	ent.conn = conn
	e.armStallLocked(ent)
	e.mu.Unlock()

	startNonce := make([]byte, startNonceBytes)
	if _, err := rand.Read(startNonce); err != nil {
		e.endChannelConn(ent)
		e.senderFail(ent, "protocol_error")
		return channelStop
	}
	e.mu.Lock()
	ent.starts++
	if ent.starts > 1 {
		ent.resumes++
	}
	over := ent.resumes > MaxResumes
	e.mu.Unlock()
	if over {
		e.endChannelConn(ent)
		e.senderFail(ent, "connection_lost")
		return channelStop
	}

	startRecord, err := marshalRecord(&localpb.TransferRecord{Record: &localpb.TransferRecord_Start{Start: &localpb.TransferStart{
		OfferId: offerID,
		Token:   token,
		Nonce:   startNonce,
	}}})
	if err != nil {
		e.endChannelConn(ent)
		e.senderFail(ent, "protocol_error")
		return channelStop
	}
	if err := conn.sendRecord(startRecord); err != nil {
		return e.channelSendEnded(ent, conn.status(err), conn)
	}
	e.mu.Lock()
	if ent.conn == conn {
		conn.startAt = e.clock.now()
		conn.readyTimer = e.clock.afterFunc(ReadyTimeout, func() { e.lateReady(ent, conn) })
	}
	e.mu.Unlock()

	ready, outcome := e.recvReady(ent, conn, secret, offerID, startNonce, size)
	if outcome != channelContinue {
		return outcome
	}

	session, err := newSealSession(secret, offerID, startNonce, ready.GetNonce(), true)
	if err != nil {
		e.endChannelConn(ent)
		e.senderFail(ent, "protocol_error")
		return channelStop
	}
	body, err := session.openSealed(ready.GetResume())
	if err != nil {
		e.endChannelConn(ent)
		e.senderFail(ent, "protocol_error")
		return channelStop
	}
	resume := body.GetResume()
	if resume == nil {
		e.endChannelConn(ent)
		e.senderFail(ent, "protocol_error")
		return channelStop
	}
	e.mu.Lock()
	if ent.conn != conn {
		// A Ready that raced the Ready timeout takes the same path as the
		// closed stream: reopen, and let the next Start count the resume.
		late := conn.lateReady
		e.mu.Unlock()
		e.endChannelConn(ent)
		if late {
			return channelAgain
		}
		return channelStop
	}
	reason := readyOffsetReason(resume.GetOffset(), ent.acked, ent.sentEnd, size)
	if reason != "" {
		e.mu.Unlock()
		e.endChannelConn(ent)
		e.senderFail(ent, reason)
		return channelStop
	}
	ent.session = session
	if ent.state == StateAccepted {
		e.transitionLocked(ent, StateTransferring, 0)
	}
	if resume.GetOffset() > ent.acked {
		ent.acked = resume.GetOffset()
		e.markProgressLocked(ent)
	}
	e.mu.Unlock()

	incoming := make(chan channelIncoming, 8)
	stopReader := make(chan struct{})
	go func() {
		for {
			raw, err := conn.recvRecord()
			if err != nil {
				if errors.Is(err, errRecordTooLarge) {
					err = errProtocolRecord
				}
				select {
				case incoming <- channelIncoming{err: err}:
				case <-stopReader:
				}
				return
			}
			rec, err := unmarshalRecord(raw)
			if err != nil || rec.GetSealed() == nil {
				select {
				case incoming <- channelIncoming{err: errProtocolRecord}:
				case <-stopReader:
				}
				return
			}
			b, err := session.openSealed(rec.GetSealed())
			select {
			case incoming <- channelIncoming{body: b, err: err}:
			case <-stopReader:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	finish := func() { close(stopReader) }

	off := resume.GetOffset()
	for off < size {
		if outcome, more := e.senderDrainIncoming(ent, conn, incoming, size); !more {
			finish()
			return outcome
		}
		var n int
		block := make([]byte, BlockSize)
		ent.opMu.Lock()
		e.mu.Lock()
		live := ent.source == src
		e.mu.Unlock()
		if live && src != nil {
			n, err = src.ReadBlock(int64(off), block)
		} else {
			err = ErrSourceChanged
		}
		ent.opMu.Unlock()
		if err != nil {
			finish()
			e.endChannelConn(ent)
			e.senderFail(ent, "source_changed")
			return channelStop
		}
		e.mu.Lock()
		over := byteCapExceeded(ent.dataSent+uint64(n), size)
		e.mu.Unlock()
		if over {
			finish()
			e.endChannelConn(ent)
			e.senderFail(ent, "connection_lost")
			return channelStop
		}
		body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: off, Data: block[:n]}}}
		if err := conn.sealAndSend(session, body); err != nil {
			outcome := e.awaitSenderSendFailure(ent, conn, incoming, size, life)
			finish()
			return outcome
		}
		e.mu.Lock()
		if end := off + uint64(n); end > ent.sentEnd {
			ent.sentEnd = end
		}
		ent.dataSent += uint64(n)
		conn.bytes += uint64(n)
		e.mu.Unlock()
		off += uint64(n)
	}

	ent.opMu.Lock()
	unchanged := src.Unchanged()
	ent.opMu.Unlock()
	if unchanged != nil {
		finish()
		e.endChannelConn(ent)
		e.senderFail(ent, "source_changed")
		return channelStop
	}
	if err := conn.sealAndSend(session, &localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}}); err != nil {
		outcome := e.awaitSenderSendFailure(ent, conn, incoming, size, life)
		finish()
		return outcome
	}
	e.mu.Lock()
	conn.endSent = true
	e.mu.Unlock()

	for {
		select {
		case ev := <-incoming:
			outcome, more := e.senderHandleBody(ent, conn, ev, size)
			if !more {
				finish()
				return outcome
			}
		case <-life:
			finish()
			return channelStop
		case <-e.ctx.Done():
			finish()
			return channelStop
		}
	}
}

// channelIncoming is one body the sender's reader delivered, or its error.
type channelIncoming struct {
	body *localpb.SealedBody
	err  error
}

// recvReady waits for the receiver's Ready on a new connection.
func (e *Engine) recvReady(ent *entry, conn *channelConn, secret []byte, offerID string, startNonce []byte, size uint64) (*localpb.TransferReady, channelOutcome) {
	for {
		raw, err := conn.recvRecord()
		if err != nil {
			if errors.Is(err, errRecordTooLarge) {
				e.endChannelConn(ent)
				e.senderFail(ent, "protocol_error")
				return nil, channelStop
			}
			return nil, e.channelSendEnded(ent, err, conn)
		}
		rec, err := unmarshalRecord(raw)
		if err != nil {
			e.endChannelConn(ent)
			e.senderFail(ent, "protocol_error")
			return nil, channelStop
		}
		switch {
		case rec.GetAbort() != nil:
			abort := rec.GetAbort()
			if !clearAbortReason(abort.GetReason()) || len(abort.GetDetail()) > MaxDetailBytes {
				e.endChannelConn(ent)
				e.senderFail(ent, "protocol_error")
				return nil, channelStop
			}
			e.abortEnd(ent, abort.GetReason())
			return nil, channelStop
		case rec.GetReady() != nil:
			e.mu.Lock()
			if conn.readyTimer != nil {
				conn.readyTimer.stop()
				conn.readyTimer = nil
			}
			e.mu.Unlock()
			return rec.GetReady(), channelContinue
		default:
			e.endChannelConn(ent)
			e.senderFail(ent, "protocol_error")
			return nil, channelStop
		}
	}
}

// senderDrainIncoming handles every body already delivered, and reports
// whether the send may continue.
func (e *Engine) senderDrainIncoming(ent *entry, conn *channelConn, incoming <-chan channelIncoming, size uint64) (channelOutcome, bool) {
	for {
		select {
		case ev := <-incoming:
			outcome, more := e.senderHandleBody(ent, conn, ev, size)
			if !more {
				return outcome, false
			}
		default:
			return channelContinue, true
		}
	}
}

// senderHandleBody applies one body the receiver sent. It reports the transfer's
// outcome and whether another body may follow.
func (e *Engine) senderHandleBody(ent *entry, conn *channelConn, ev channelIncoming, size uint64) (channelOutcome, bool) {
	if ev.err != nil {
		if isProtocolBodyError(ev.err) {
			e.endChannelConn(ent)
			e.senderFail(ent, "protocol_error")
			return channelStop, false
		}
		return e.channelSendEnded(ent, ev.err, conn), false
	}
	b := ev.body
	switch {
	case b.GetAck() != nil:
		off := b.GetAck().GetOffset()
		e.mu.Lock()
		reason := ackOffsetReason(off, ent.acked, ent.sentEnd)
		if reason != "" {
			e.mu.Unlock()
			e.endChannelConn(ent)
			e.senderFail(ent, reason)
			return channelStop, false
		}
		conn.acks++
		limit := ackLimit(conn.bytes, e.clock.now().Sub(conn.startAt))
		if conn.acks > limit {
			e.mu.Unlock()
			e.endChannelConn(ent)
			e.senderFail(ent, "protocol_error")
			return channelStop, false
		}
		ent.acked = off
		e.markProgressLocked(ent)
		e.mu.Unlock()
		return channelContinue, true
	case b.GetDone() != nil:
		e.mu.Lock()
		if !conn.endSent || ent.sentEnd < size {
			e.mu.Unlock()
			e.endChannelConn(ent)
			e.senderFail(ent, "protocol_error")
			return channelStop, false
		}
		ent.awaitingResult = true
		e.markProgressLocked(ent)
		e.mu.Unlock()
		e.endChannelConn(ent)
		return channelStop, false
	case b.GetAbort() != nil:
		if !sealedAbortReason(b.GetAbort().GetReason()) {
			e.endChannelConn(ent)
			e.senderFail(ent, "protocol_error")
			return channelStop, false
		}
		e.abortEnd(ent, b.GetAbort().GetReason())
		return channelStop, false
	default:
		e.endChannelConn(ent)
		e.senderFail(ent, "protocol_error")
		return channelStop, false
	}
}

// abortEnd ends a transfer the other side aborted with reason, without
// answering with a result of its own.
func (e *Engine) abortEnd(ent *entry, reason string) {
	var part *Part
	var dir *ReceiveDir
	var src *Source
	var direct *directState
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		return
	}
	ev := e.failLocked(ent, reason, KindFailed)
	part, dir, src, direct = takeResourcesLocked(ent)
	e.mu.Unlock()
	releaseResources(ent, part, dir, src, direct)
	e.enqueueEvent(ev)
}

// lateReady closes a sender's stream on which no Ready arrived within
// ReadyTimeout and counts the failed resume.
func (e *Engine) lateReady(ent *entry, c *channelConn) {
	e.mu.Lock()
	if e.closed || ent.state.terminal() || ent.conn != c {
		e.mu.Unlock()
		return
	}
	c.lateReady = true
	if ent.conn == c {
		// The stream is closed now, so its own timers must not fire later.
		e.stopConnTimersLocked(c)
		ent.conn = nil
		ent.session = nil
	}
	e.mu.Unlock()
	c.cancel()
}

// channelSendEnded maps a sender's stream ending to the transfer's outcome.
func (e *Engine) channelSendEnded(ent *entry, err error, c *channelConn) channelOutcome {
	if e.ctx.Err() != nil {
		e.endChannelConn(ent)
		return channelStop
	}
	if c != nil {
		e.mu.Lock()
		late := c.lateReady
		e.mu.Unlock()
		if late {
			e.endChannelConn(ent)
			return channelAgain
		}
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

// isProtocolBodyError reports a record the other side may not send, which ends
// the transfer with protocol_error rather than a reopened stream.
func isProtocolBodyError(err error) bool {
	return errors.Is(err, errProtocolRecord) || errors.Is(err, errSealAuthentication) ||
		errors.Is(err, errSealedBodyMalformed) || errors.Is(err, errNotSealed) || errors.Is(err, errRecordTooLarge)
}

// streamStatus returns the status a stream ended with, reading it when a local
// Send failure carries none.
func streamStatus(stream localpb.Local_TransferClient, err error) error {
	if err == nil {
		return nil
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		return err
	}
	if _, rerr := stream.Recv(); rerr != nil {
		return rerr
	}
	return err
}

// awaitSenderSendFailure waits for the reader's report of the stream's status
// after a Send failed, and maps it to the transfer's outcome.
func (e *Engine) awaitSenderSendFailure(ent *entry, conn *channelConn, incoming <-chan channelIncoming, size uint64, life <-chan struct{}) channelOutcome {
	for {
		select {
		case ev := <-incoming:
			if ev.err != nil {
				if isProtocolBodyError(ev.err) {
					e.endChannelConn(ent)
					e.senderFail(ent, "protocol_error")
					return channelStop
				}
				return e.channelSendEnded(ent, ev.err, conn)
			}
			if outcome, more := e.senderHandleBody(ent, conn, ev, size); !more {
				return outcome
			}
		case <-life:
			return channelStop
		case <-e.ctx.Done():
			return channelStop
		}
	}
}
