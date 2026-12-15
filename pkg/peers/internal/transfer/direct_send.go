package transfer

import (
	"errors"
	"net"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// startDirectSend starts the sender's direct-copy work for an accepted
// transfer.
func (e *Engine) startDirectSend(ent *entry) {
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
		e.runDirectSend(ent)
	}()
}

// runDirectSend connects to the receiver's direct-copy socket, sends the source
// descriptor and waits for the receiver's progress and outcome. A handshake
// failure before the receiver's acknowledgement falls back to the sealed path;
// a failure after it ends the transfer.
func (e *Engine) runDirectSend(ent *entry) {
	e.mu.Lock()
	if e.closed || ent.state.terminal() || ent.direct == nil {
		e.mu.Unlock()
		return
	}
	path := ent.direct.socketPath
	token := append([]byte(nil), ent.direct.token...)
	offerID := ent.offerID
	e.mu.Unlock()
	if path == "" || len(token) != 32 {
		e.directFallback(ent)
		return
	}
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		e.directFallback(ent)
		return
	}
	if !directPeerUIDMatches(conn) {
		_ = conn.Close()
		e.directFallback(ent)
		return
	}
	e.mu.Lock()
	if e.closed || ent.state.terminal() || ent.direct == nil {
		e.mu.Unlock()
		_ = conn.Close()
		return
	}
	ent.direct.conn = conn
	src := ent.source
	e.mu.Unlock()

	var msg *localpb.DirectCopySource
	var fd = -1
	ent.opMu.Lock()
	e.mu.Lock()
	live := src != nil && ent.source == src
	e.mu.Unlock()
	if live {
		msg, fd, err = src.directSourceMessage(offerID, token)
	} else {
		err = errors.New("direct copy: the source is closed")
	}
	ent.opMu.Unlock()
	if err != nil {
		_ = conn.Close()
		e.directFallback(ent)
		return
	}
	defer func() {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
	}()
	frame, err := marshalDirectFrame(&localpb.DirectCopyMessage{Msg: &localpb.DirectCopyMessage_Source{Source: msg}})
	if err != nil {
		_ = conn.Close()
		e.directFallback(ent)
		return
	}
	if err := sendFrameWithFD(conn, frame, fd); err != nil {
		_ = conn.Close()
		e.directFallback(ent)
		return
	}
	_ = unix.Close(fd)
	fd = -1

	for {
		m, err := readDirectMessage(conn)
		if err != nil {
			e.mu.Lock()
			acked := ent.directAcked
			terminal := e.closed || ent.state.terminal()
			e.mu.Unlock()
			if terminal {
				_ = conn.Close()
				return
			}
			if !acked {
				_ = conn.Close()
				e.directFallback(ent)
				return
			}
			e.directSenderFail(ent, "connection_lost")
			return
		}
		switch kind := m.GetMsg().(type) {
		case *localpb.DirectCopyMessage_Progress:
			if !e.directNoteProgress(ent, kind.Progress.GetVerifiedOffset()) {
				return
			}
		case *localpb.DirectCopyMessage_Outcome:
			e.mu.Lock()
			acked := ent.directAcked
			terminal := e.closed || ent.state.terminal()
			e.mu.Unlock()
			if terminal {
				_ = conn.Close()
				return
			}
			if !acked {
				_ = conn.Close()
				e.directFallback(ent)
				return
			}
			e.directHandleOutcome(ent, kind.Outcome)
			return
		default:
			e.mu.Lock()
			acked := ent.directAcked
			terminal := e.closed || ent.state.terminal()
			e.mu.Unlock()
			if terminal {
				return
			}
			if !acked {
				_ = conn.Close()
				e.directFallback(ent)
				return
			}
			e.directSenderFail(ent, "protocol_error")
			return
		}
	}
}

// directFallback abandons a direct-copy attempt that failed before the
// receiver acknowledged it and continues over the sealed channel path.
func (e *Engine) directFallback(ent *entry) {
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		return
	}
	var direct *directState
	if ent.direct != nil {
		direct = ent.direct
		ent.direct = nil
	}
	secret, err := agreeSecret(ent.privateKey, ent.acceptKey)
	if err != nil {
		e.mu.Unlock()
		closeDirectState(direct)
		e.senderFail(ent, "protocol_error")
		return
	}
	ent.secret = secret
	ent.acceptKey = nil
	e.mu.Unlock()
	closeDirectState(direct)
	e.runChannelSend(ent)
}

// directNoteProgress records one progress report from the receiver. The first
// one acknowledges the direct handshake.
func (e *Engine) directNoteProgress(ent *entry, off uint64) bool {
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		return false
	}
	if off > uint64(ent.size) {
		e.mu.Unlock()
		e.directSenderFail(ent, "protocol_error")
		return false
	}
	ent.directAcked = true
	if off > ent.acked {
		ent.acked = off
	}
	if off == uint64(ent.size) {
		ent.directFull = true
	}
	if ent.state == StateAccepted {
		e.transitionLocked(ent, StateTransferring, 0)
	}
	e.markProgressLocked(ent)
	e.mu.Unlock()
	return true
}

// directHandleOutcome ends the sender's transfer from the receiver's final
// direct-copy outcome. The receiver reports the result through the Broker; the
// sender only ends its own state and sends no result of its own.
func (e *Engine) directHandleOutcome(ent *entry, out *localpb.DirectCopyOutcome) {
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		return
	}
	var ev *Event
	switch out.GetOutcome() {
	case "completed":
		ent.bytes = int64(out.GetBytes())
		ev = e.endLocked(ent, StateCompleted, KindCompleted)
	case "failed":
		ev = e.failLocked(ent, out.GetReason(), KindFailed)
	case "cancelled":
		ent.reason = "cancelled"
		ev = e.endLocked(ent, StateCancelled, KindCancelled)
	case "expired":
		ent.reason = "expired"
		ev = e.endLocked(ent, StateExpired, KindExpired)
	default:
		ev = e.failLocked(ent, "protocol_error", KindFailed)
	}
	part, dir, src, direct := takeResourcesLocked(ent)
	e.mu.Unlock()
	releaseResources(ent, part, dir, src, direct)
	e.enqueueEvent(ev)
}

// directSenderFail ends a direct-copy sender transfer failed without sending a
// result, since the receiver reports the result through the Broker.
func (e *Engine) directSenderFail(ent *entry, reason string) {
	e.mu.Lock()
	if e.closed || ent.state.terminal() {
		e.mu.Unlock()
		return
	}
	ev := e.failLocked(ent, reason, KindFailed)
	part, dir, src, direct := takeResourcesLocked(ent)
	e.mu.Unlock()
	releaseResources(ent, part, dir, src, direct)
	e.enqueueEvent(ev)
}
