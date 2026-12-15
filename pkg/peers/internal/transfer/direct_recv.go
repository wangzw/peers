package transfer

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"io"
	"net"
	"os"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// startDirectRecv starts the receiver's direct-copy accept loop for an accepted
// channel transfer that offered a direct copy.
func (e *Engine) startDirectRecv(ent *entry) {
	e.mu.Lock()
	if e.closed || ent.state.terminal() || ent.direct == nil || ent.direct.listener == nil {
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
		e.runDirectRecv(ent)
	}()
}

// runDirectRecv accepts direct-copy connections until one establishes the
// direct path, the sealed path wins or the transfer ends.
func (e *Engine) runDirectRecv(ent *entry) {
	for {
		e.mu.Lock()
		var l *directListener
		if ent.direct != nil {
			l = ent.direct.listener
		}
		stopped := e.closed || ent.state.terminal() || ent.pathWon != "" || l == nil
		e.mu.Unlock()
		if stopped {
			return
		}
		conn, err := l.ln.AcceptUnix()
		if err != nil {
			return
		}
		e.mu.Lock()
		if e.closed || ent.state.terminal() || ent.pathWon != "" || ent.direct == nil || ent.direct.listener != l {
			e.mu.Unlock()
			_ = conn.Close()
			return
		}
		ent.direct.conn = conn
		e.mu.Unlock()

		claimed, keepListening := e.directRecvConn(ent, l, conn)
		if claimed {
			return
		}
		e.mu.Lock()
		if ent.direct != nil && ent.direct.conn == conn {
			ent.direct.conn = nil
		}
		e.mu.Unlock()
		_ = conn.Close()
		if !keepListening {
			return
		}
	}
}

// directRecvConn handles one direct-copy connection. It returns whether the
// direct path was claimed and, when not claimed, whether to keep listening.
func (e *Engine) directRecvConn(ent *entry, l *directListener, conn *net.UnixConn) (claimed, keepListening bool) {
	if !directPeerUIDMatches(conn) {
		return false, true
	}
	src, sfile, err := readDirectSource(conn)
	if err != nil || sfile == nil {
		return false, true
	}

	e.mu.Lock()
	if e.closed || ent.state.terminal() || ent.pathWon != "" || ent.direct == nil || ent.direct.listener != l {
		e.mu.Unlock()
		_ = sfile.Close()
		return false, false
	}
	offer := ent.offer
	offerID, sha := ent.offerID, ent.sha256
	token := append([]byte(nil), ent.direct.token...)
	e.mu.Unlock()
	if err := verifyDirectSource(sfile, offer, offerID, sha, token, src); err != nil {
		_ = sfile.Close()
		return false, true
	}

	e.mu.Lock()
	if e.closed || ent.state.terminal() || ent.pathWon != "" || ent.direct == nil || ent.direct.listener != l {
		e.mu.Unlock()
		_ = sfile.Close()
		return false, false
	}
	ackDone := make(chan struct{})
	ent.directAckDone = ackDone
	e.mu.Unlock()
	if hook := beforeDirectAck; hook != nil {
		hook(conn)
	}
	err = writeDirectProgress(conn, 0)
	if hook := afterDirectAck; hook != nil {
		hook()
	}
	e.mu.Lock()
	if ent.directAckDone == ackDone {
		ent.directAckDone = nil
	}
	if err == nil {
		ent.directAckSent = true
	}
	close(ackDone)
	if err != nil {
		e.mu.Unlock()
		_ = sfile.Close()
		return false, true
	}
	if e.closed || ent.state.terminal() || ent.pathWon != "" || ent.direct == nil || ent.direct.listener != l {
		terminal := ent.incoming && (ent.state.terminal() || e.closed)
		e.mu.Unlock()
		_ = sfile.Close()
		return terminal, false
	}
	ent.pathWon = "direct"
	ent.direct.listener = nil
	if ent.state == StateAccepted {
		e.transitionLocked(ent, StateTransferring, 0)
	}
	e.endChannelConnLocked(ent)
	e.mu.Unlock()
	l.close()
	e.directRecvCopy(ent, conn, sfile, src)
	_ = sfile.Close()
	return true, false
}

// beforeDirectAck runs before the receiver writes its zero-offset progress
// acknowledgement. Tests set it to fail the connection before the ack.
var beforeDirectAck func(conn *net.UnixConn)

// afterDirectAck runs after the receiver writes its zero-offset progress
// acknowledgement and before it claims the direct path. Tests set it to hold
// the transfer between the acknowledgement and the claim.
var afterDirectAck func()

// beforeDirectBlockRead runs before each block's stat recheck and read. Tests
// set it to change the source; production code leaves it nil.
var beforeDirectBlockRead func(offset int64)

// directRecvCopy copies the source descriptor's blocks into the part file,
// checking each block's digest and the source's stat identity, and publishes
// the verified file.
func (e *Engine) directRecvCopy(ent *entry, conn *net.UnixConn, sfile *os.File, src *localpb.DirectCopySource) {
	local, agentID, ok := e.local()
	if !ok {
		e.directRecvFail(ent, conn, "connection_lost")
		return
	}
	expected := directStatFromProto(src.GetStat())
	size := src.GetSize()
	sha := src.GetSha256()
	offerID := src.GetOfferId()
	blocks := src.GetBlockSha256()
	buf := make([]byte, BlockSize)
	verified := uint64(0)
	for i := uint64(0); verified < size; i++ {
		e.mu.Lock()
		stop := e.closed || ent.state.terminal() || ent.publishing
		e.mu.Unlock()
		if stop {
			return
		}
		if hook := beforeDirectBlockRead; hook != nil {
			hook(int64(verified))
		}
		got, err := directFileStat(sfile)
		if err != nil || !sameDirectStat(got, expected) {
			e.directRecvFail(ent, conn, "source_changed")
			return
		}
		want := BlockSize
		if remaining := size - verified; remaining < uint64(want) {
			want = int(remaining)
		}
		n, err := sfile.ReadAt(buf[:want], int64(verified))
		if err != nil && !errors.Is(err, io.EOF) {
			e.directRecvFail(ent, conn, "source_changed")
			return
		}
		if n != want {
			e.directRecvFail(ent, conn, "source_changed")
			return
		}
		sum := sha256.Sum256(buf[:n])
		if i >= uint64(len(blocks)) || subtle.ConstantTimeCompare(sum[:], blocks[i]) != 1 {
			e.directRecvFail(ent, conn, "source_changed")
			return
		}
		e.mu.Lock()
		part := ent.part
		active := !e.closed && !ent.state.terminal() && !ent.publishing
		e.mu.Unlock()
		if !active {
			return
		}
		if part == nil {
			e.directRecvFail(ent, conn, "write_failed")
			return
		}
		ent.opMu.Lock()
		werr := part.WriteAt(int64(verified), buf[:n])
		ent.opMu.Unlock()
		if werr != nil {
			e.directRecvFail(ent, conn, directWriteReason(werr))
			return
		}
		verified += uint64(n)
		e.mu.Lock()
		if e.closed || ent.state.terminal() || ent.publishing {
			e.mu.Unlock()
			return
		}
		ent.verified = verified
		e.markProgressLocked(ent)
		e.mu.Unlock()
		if err := e.reportFileProgress(e.ctx, local, agentID, offerID, verified); err != nil {
			e.directRecvReportEnded(ent, conn, err)
			return
		}
		if err := writeDirectProgress(conn, verified); err != nil {
			if berr := e.reportFileProgress(e.ctx, local, agentID, offerID, verified); berr != nil {
				e.directRecvReportEnded(ent, conn, berr)
				return
			}
			e.directRecvFail(ent, conn, "connection_lost")
			return
		}
		testDirectCopyPause(verified)
		testDirectCopyChangeSource(sfile, verified)
	}
	got, err := directFileStat(sfile)
	if err != nil || !sameDirectStat(got, expected) {
		e.directRecvFail(ent, conn, "source_changed")
		return
	}
	e.directRecvPublish(ent, conn, size, sha)
}

// reportFileProgress tells the Broker the direct-copy receiver's verified
// offset.
func (e *Engine) reportFileProgress(ctx context.Context, local localpb.LocalClient, agentID, offerID string, offset uint64) error {
	_, err := local.ReportFileProgress(ctx, &localpb.ReportFileProgressRequest{
		AgentId:        agentID,
		OfferId:        offerID,
		VerifiedOffset: offset,
	})
	return err
}

// directRecvReportEnded aborts a direct copy whose progress report the Broker
// answered because the offer already ended, first telling the sender the same
// outcome over the direct socket so it does not report a lost connection.
func (e *Engine) directRecvReportEnded(ent *entry, conn *net.UnixConn, err error) {
	e.mu.Lock()
	stopped := e.closed || ent.state.terminal()
	e.mu.Unlock()
	if stopped {
		return
	}
	sendOutcome := func(outcome, reason string) {
		if conn == nil {
			return
		}
		_ = writeDirectMessage(conn, &localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Outcome{Outcome: &localpb.DirectCopyOutcome{
			Outcome: outcome,
			Reason:  reason,
		}}})
	}
	switch status.Code(err) {
	case codes.Canceled:
		sendOutcome("cancelled", "cancelled")
		e.channelEnded(ent, StateCancelled, KindCancelled)
	case codes.DeadlineExceeded:
		sendOutcome("expired", "expired")
		e.channelEnded(ent, StateExpired, KindExpired)
	default:
		sendOutcome("failed", "connection_lost")
		e.abortEnd(ent, "connection_lost")
	}
}

// directWriteReason maps a part-file write failure to its result reason.
func directWriteReason(err error) string {
	switch {
	case errors.Is(err, ErrSizeMismatch):
		return "size_mismatch"
	case errors.Is(err, ErrNoSpace):
		return "no_space"
	default:
		return "write_failed"
	}
}

// directRecvFail ends an incoming direct copy failed, tells the sender over the
// direct socket, releases the part file and reports the result through the
// Broker.
func (e *Engine) directRecvFail(ent *entry, conn *net.UnixConn, reason string) {
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		return
	}
	msgID := randomUUID()
	ent.resultMsgID = msgID
	peer, offerID := ent.peer, ent.offerID
	failed := e.failLocked(ent, reason, KindFailed)
	part, dir, src, direct := takeResourcesLocked(ent)
	e.mu.Unlock()
	if conn != nil {
		_ = writeDirectMessage(conn, &localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Outcome{Outcome: &localpb.DirectCopyOutcome{
			Outcome: "failed",
			Reason:  reason,
		}}})
	}
	releaseResources(ent, part, dir, src, direct)
	e.enqueueEvent(failed)
	if report := reportKindOf(reason); report != 0 {
		if local, agentID, ok := e.local(); ok {
			e.reportEvent(local, agentID, report, offerID, "")
		}
	}
	e.sendResult(ent, peer, offerID, "failed", reason, 0, securityReason(reason), msgID)
}

// directRecvPublish runs the end check, publishes the received file and
// reports the completed result through the Broker and as a direct-copy outcome.
func (e *Engine) directRecvPublish(ent *entry, conn *net.UnixConn, size uint64, sha string) {
	e.mu.Lock()
	if e.closed || ent.state.terminal() || ent.publishing {
		e.mu.Unlock()
		return
	}
	part := ent.part
	if part == nil {
		e.mu.Unlock()
		e.directRecvFail(ent, conn, "write_failed")
		return
	}
	peer, offerID := ent.peer, ent.offerID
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
	testDirectCopyHashMismatch(part)
	ent.opMu.Lock()
	localPath, err := part.Finish(sha)
	ent.opMu.Unlock()
	if err != nil {
		clearPublishing()
		switch {
		case errors.Is(err, ErrChecksumMismatch):
			e.directRecvFail(ent, conn, "checksum_mismatch")
		case errors.Is(err, ErrSizeMismatch):
			e.directRecvFail(ent, conn, "size_mismatch")
		case errors.Is(err, ErrNoSpace):
			e.directRecvFail(ent, conn, "no_space")
		default:
			e.directRecvFail(ent, conn, "write_failed")
		}
		return
	}
	if conn != nil {
		_ = writeDirectMessage(conn, &localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Outcome{Outcome: &localpb.DirectCopyOutcome{
			Outcome: "completed",
			Bytes:   size,
		}}})
	}
	testDirectCopyCompleted()

	e.mu.Lock()
	receiveDir := ""
	if ent.localInfo != nil {
		receiveDir = ent.localInfo.ReceiveDir
	}
	ent.part = nil
	dir := ent.dir
	ent.dir = nil
	ent.localPath = localPath
	ent.bytes = int64(size)
	ent.localInfo = &LocalInfo{ReceiveDir: receiveDir, Path: localPath, Mode: 0o600, Checked: true}
	ent.publishing = false
	if ent.pubDone != nil {
		close(ent.pubDone)
		ent.pubDone = nil
	}
	direct := ent.direct
	ent.direct = nil
	if e.closed || ent.state.terminal() {
		timedOut := ent.pubTimedOut
		closeCtx := e.closeCtx
		ent.state = StateCompleted
		if ent.ended.IsZero() {
			ent.ended = e.clock.now()
		}
		msgID := randomUUID()
		ent.resultMsgID = msgID
		e.mu.Unlock()
		closeDirectState(direct)
		if dir != nil {
			_ = dir.Close()
		}
		if !timedOut && closeCtx != nil {
			fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{Outcome: "completed", Bytes: size}}}
			if err := e.sendFileMessage(closeCtx, peer, fm, msgID); err != nil {
				e.log.Warn("adapter: sending the closing completed result failed", "offer_id", offerID, "error", err)
			}
		}
		return
	}
	msgID := randomUUID()
	ent.resultMsgID = msgID
	ev := e.endLocked(ent, StateCompleted, KindReceived)
	e.mu.Unlock()
	closeDirectState(direct)
	if dir != nil {
		_ = dir.Close()
	}
	e.enqueueEvent(ev)
	e.sendResult(ent, peer, offerID, "completed", "", int64(size), false, msgID)
}

// writeDirectProgress sends one progress message to the sender.
func writeDirectProgress(conn net.Conn, offset uint64) error {
	return writeDirectMessage(conn, &localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Progress{Progress: &localpb.DirectCopyProgress{VerifiedOffset: offset}}})
}
