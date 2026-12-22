package link

import (
	"context"
	"fmt"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/pairing/pairingpb"
	"github.com/wangzw/peers/internal/relayclient"
)

func (l *Link) nonce() ([]byte, error) {
	b := make([]byte, nonceSize)
	n, err := l.randRead(b)
	if err != nil {
		return nil, err
	}
	if n != len(b) {
		return nil, fmt.Errorf("the random source returned %d of %d bytes", n, len(b))
	}
	return b, nil
}

func (l *Link) timerCtx(d time.Duration) (context.Context, func()) {
	ctx, cancel := context.WithCancel(context.Background())
	stop := l.clock.AfterFunc(d, cancel)
	return ctx, func() {
		if stop != nil {
			stop()
		}
		cancel()
	}
}

// sendHalfCloser is the send half of a gRPC client stream. Closing it after the
// Reject writes the frames still buffered before the half-close; server streams
// have no send-side half-close.
type sendHalfCloser interface {
	CloseSend() error
}

// lingerAfterSend sends one frame and keeps the connection open for at most
// rejectLinger, the same deadline bounding the write, then closes it. Its
// goroutine must not outlive the connection or the Link and stops the timer
// when it exits. send writes exactly one frame.
func (l *Link) lingerAfterSend(c *conn, send func(context.Context) error) error {
	c.lingering.Store(true)
	ctx, cancel := context.WithCancel(l.rootCtx)
	stop := l.clock.AfterFunc(l.rejectLinger, cancel)
	go func() {
		select {
		case <-ctx.Done():
		case <-c.done():
		}
		if stop != nil {
			stop()
		}
		cancel()
		c.closeAsync(FailProtocol)
		if l.onRejectLingerExit != nil {
			l.onRejectLingerExit()
		}
	}()
	if err := send(ctx); err != nil {
		cancel()
		return err
	}
	// Half-close so the Reject ends with an orderly write, not the abrupt close
	// at the end of the linger; the connection stays up until the linger ends.
	if hc, ok := c.stream.(sendHalfCloser); ok {
		_ = hc.CloseSend()
	}
	return nil
}

// rejectAndLinger sends a Reject through the linger: a send returns once the
// frame is buffered, so closing right away can drop it.
func (l *Link) rejectAndLinger(c *conn, reason linkpb.RejectReason) {
	l.rejectAndLingerFrom(c, reason, false)
}

// rejectAndLingerFrom sends a Reject carrying fromAcceptor through the linger.
func (l *Link) rejectAndLingerFrom(c *conn, reason linkpb.RejectReason, fromAcceptor bool) {
	_ = l.lingerAfterSend(c, func(ctx context.Context) error {
		return c.sendDirect(ctx, encodeRejectFrom(reason, fromAcceptor))
	})
}

func (l *Link) rejectUnknown(c *conn, fp Fingerprint) {
	l.rejectAndLinger(c, linkpb.RejectReason_REJECT_REASON_NOT_A_PEER)
	event := config.Event{
		Time:   l.clock.Now(),
		Event:  config.EventConnectionRejected,
		Peer:   &config.PeerRef{Fingerprint: fp},
		Detail: "not a peer",
	}
	if source := sourcePrefix(c.id.remote); source != "" {
		event.MergeKey = source
		event.Detail = "not a peer from " + source
	}
	l.settings.Audit(event)
}

func (l *Link) auditPeerRejected(fp Fingerprint) {
	alias, _ := l.peers.Alias(fp)
	l.settings.Audit(config.Event{
		Time:  l.clock.Now(),
		Event: config.EventRejectedByPeer,
		Peer: &config.PeerRef{
			Fingerprint: fp,
			Alias:       alias,
		},
	})
	l.logger.Warn("link: peer no longer treats this Broker as a peer",
		"peer", fp.String())
}

// closeAfterFailedHandshake is a no-op when a rejection linger owns the close.
func (c *conn) closeAfterFailedHandshake(reason FailReason) {
	if c.lingering.Load() {
		return
	}
	c.closeAsync(reason)
}

func failedHandshakeReason(failure FailReason) FailReason {
	if failure == FailNone {
		return FailConnectionLost
	}
	return failure
}

// failFromReject maps a Reject received by an opener with role openerRole and
// the Reject's from_acceptor flag to the opener's failure reason.
func failFromReject(r linkpb.RejectReason, fromAcceptor bool, openerRole pairing.Role) FailReason {
	switch r {
	case linkpb.RejectReason_REJECT_REASON_NOT_A_PEER:
		return FailNotAPeer
	case linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH:
		if openerRole == pairing.RoleAcceptor {
			if fromAcceptor {
				return FailBothAcceptors
			}
			return failOldDialerRoleMismatch
		}
		return FailRoleMismatch
	case linkpb.RejectReason_REJECT_REASON_PROTOCOL_VERSION_INCOMPATIBLE:
		return FailVersionIncompatible
	case linkpb.RejectReason_REJECT_REASON_DUPLICATE:
		return failDuplicate
	default:
		return FailProtocol
	}
}

// inboundHandshakeMark remembers the phase an inbound answer changed to
// handshaking, so a failed or closed answer can return the record to it.
type inboundHandshakeMark struct {
	rec  *record
	prev Phase
	set  bool
}

// checkInboundOneLink runs the one-link rule for an inbound opening Hello and,
// in the same critical section, moves a record that holds no installed
// connection and is not being replaced to handshaking. It reports duplicate
// when the installed connection is kept. The caller must restore the mark when
// the answer fails or closes without installing.
func (l *Link) checkInboundOneLink(fp Fingerprint, openedHere bool) (duplicate bool, mark inboundHandshakeMark) {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec := l.records[fp]
	if rec == nil {
		return false, mark
	}
	if rec.conn != nil {
		return l.oneLinkKeepsInstalledLocked(rec, openedHere), mark
	}
	if !rec.replacing {
		mark = inboundHandshakeMark{rec: rec, prev: rec.phase, set: true}
		rec.inboundAnswers++
		rec.phase = PhaseHandshaking
	}
	return false, mark
}

// restoreInboundHandshake returns a record marked by checkInboundOneLink to
// the phase it had when the answer did not install a connection, clears a kick
// token queued for a stopped record meanwhile, and acts on a KickRelay that
// arrived during the answer.
func (l *Link) restoreInboundHandshake(fp Fingerprint, mark inboundHandshakeMark) {
	if !mark.set {
		return
	}
	cfg := l.readWindowConfig()
	min := l.settings.ReconnectMin()
	var kickRec *record
	l.mu.Lock()
	rec := l.records[fp]
	if rec == mark.rec {
		if rec.inboundAnswers > 0 {
			rec.inboundAnswers--
		}
		if rec.conn == nil && rec.phase == PhaseHandshaking {
			prev := mark.prev
			if rec.roundInProgress && prev != PhaseDialing && prev != PhaseHandshaking {
				prev = PhaseDialing
			}
			rec.phase = prev
		}
		if rec.phase == PhaseStopped {
			select {
			case <-rec.kick:
			default:
			}
		}
		if rec.inboundAnswers == 0 && rec.pendingKickRelay {
			rec.pendingKickRelay = false
			switch rec.phase {
			case PhaseStopped:
				l.beginWindowLocked(rec, l.clock.Now(), windowKickRelay, cfg)
			case PhaseBackoff:
				kickRec = rec
			}
		}
	}
	l.mu.Unlock()
	if kickRec != nil {
		l.armRelayKick(kickRec, l.randomOffset(min/2))
	}
}

// finishInboundHandshake clears the mark of an inbound answer that installed a
// connection.
func (l *Link) finishInboundHandshake(fp Fingerprint, mark inboundHandshakeMark) {
	if !mark.set {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	rec := l.records[fp]
	if rec != mark.rec {
		return
	}
	if rec.inboundAnswers > 0 {
		rec.inboundAnswers--
	}
	if rec.inboundAnswers == 0 {
		rec.pendingKickRelay = false
	}
}

func (l *Link) logVersionMismatch(fp Fingerprint, peerVersion uint32) {
	l.logger.Warn("link: protocol version mismatch", "peer", fp,
		"local", l.protocolVersion, "peer_version", peerVersion)
}

func (l *Link) noteVersionFailure(fp Fingerprint, peerVersion uint32) {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec := l.records[fp]
	if rec == nil || rec.conn != nil {
		return
	}
	rec.lastFailure = FailVersionIncompatible
	rec.peerVersion = peerVersion
	l.postFailure(fp, failureReportLocked(rec))
}

func joinSalt(openerNonce, answererNonce []byte) []byte {
	salt := make([]byte, 0, len(openerNonce)+len(answererNonce))
	salt = append(salt, openerNonce...)
	return append(salt, answererNonce...)
}

// serveInbound reads and judges the first frame of an accepted connection. On
// success the caller must continue with runConn(c, delivered); on every other
// exit the connection is closed or already closing.
func (l *Link) serveInbound(c *conn, t *trackedConn) (<-chan struct{}, bool) {
	fp := c.id.fp

	f, err := c.recv(context.Background())
	if err != nil {
		return nil, false
	}
	if t != nil {
		t.firstFrameSeen()
	}

	// A relayed connection carries the type the dialer gave the relay: a file
	// connection begins with KindDataOpen, and a link connection never does. A
	// file connection never carries a pairing handshake.
	fileConn := t != nil && t.purpose == relayclient.PurposeFile
	linkConn := t != nil && t.purpose == relayclient.PurposeLink

	// Pairing pushes the following Hello back, so the normal path below sees it.
	paired := false
	if !fileConn && f.GetKind() == pairingpb.KindPairRequest && classify(f) == classState {
		c.unread(f)
		if err := l.peers.Accept(newPairConn(c, l.protocolVersion, l.lingerAfterSend)); err != nil {
			// A pairing rejection starts its own linger and owns the close; a
			// plain handshake failure has no linger and closes here.
			c.closeAfterFailedHandshake(FailProtocol)
			return nil, false
		}
		if t != nil {
			t.authenticated()
		}
		ctx, release := l.timerCtx(l.helloTimeout)
		next, err := c.recv(ctx)
		release()
		if err != nil {
			c.closeAsync(FailProtocol)
			return nil, false
		}
		f = next
		paired = true
	}

	// Take the drop generation before the role lookup: a Drop during the lookup
	// must invalidate this connection's install, and a Drop between the lookup
	// and the handler must refuse a file-transfer connection.
	gen := l.dropGeneration(fp)
	role := l.peers.Role(fp)

	if !paired {
		// The refusal of an unknown fingerprint comes first, whatever the
		// connection type or frame: a stranger is recorded as connection_rejected
		// and never produces file_transfer_refused.
		if role == pairing.RoleUnknown {
			l.rejectUnknown(c, fp)
			return nil, false
		}

		// Only a known peer's type mismatch is a file_transfer_refused record.
		if (linkConn && f.GetKind() == linkpb.KindDataOpen) ||
			(fileConn && f.GetKind() != linkpb.KindDataOpen) {
			l.auditFileTransferRefused(fp, detailConnectionTypeMismatch)
			c.closeAsync(FailProtocol)
			return nil, false
		}

		if f.GetKind() == linkpb.KindDataOpen {
			l.serveDataOpen(c, t, f, gen)
			return nil, false
		}
	}

	if f.GetKind() != linkpb.KindHello {
		if role == pairing.RoleUnknown {
			l.rejectUnknown(c, fp)
			return nil, false
		}
		l.logger.Warn("link: unexpected first frame from a known peer", "peer", fp, "kind", f.GetKind())
		c.closeAsync(FailProtocol)
		return nil, false
	}

	// An unknown fingerprint is refused before its Hello is decoded: a stranger
	// that sends a malformed Hello must still get the "not a peer" Reject and
	// leave the connection_rejected audit record.
	if role == pairing.RoleUnknown {
		l.rejectUnknown(c, fp)
		return nil, false
	}

	hello, err := decodeHello(f)
	if err != nil {
		c.closeAsync(FailProtocol)
		return nil, false
	}

	if role == pairing.RoleUnknown {
		l.rejectUnknown(c, fp)
		return nil, false
	}

	openerRole := pairing.RoleDialer
	if hello.GetFromAcceptor() {
		openerRole = pairing.RoleAcceptor
	}
	if openerRole == role {
		l.logger.Warn("link: inbound connection claims this side's role",
			"peer", fp, "role", role.String(), "opener_acceptor", hello.GetFromAcceptor())
		l.rejectAndLingerFrom(c, linkpb.RejectReason_REJECT_REASON_ROLE_MISMATCH, role == pairing.RoleAcceptor)
		return nil, false
	}

	if hello.GetProtocolVersion() != l.protocolVersion {
		l.logVersionMismatch(fp, hello.GetProtocolVersion())
		l.noteVersionFailure(fp, hello.GetProtocolVersion())
		l.rejectAndLinger(c, linkpb.RejectReason_REJECT_REASON_PROTOCOL_VERSION_INCOMPATIBLE)
		return nil, false
	}

	// The one-link rule and the handshaking phase run under the record lock
	// before answering, reading only the installed connection, its opener and
	// the two fingerprints.
	duplicate, mark := l.checkInboundOneLink(fp, c.openedHere)
	if duplicate {
		l.rejectAndLinger(c, linkpb.RejectReason_REJECT_REASON_DUPLICATE)
		return nil, false
	}
	restorePhase := true
	defer func() {
		if restorePhase {
			l.restoreInboundHandshake(fp, mark)
		}
	}()

	// Leave the unauthenticated registry before answering, so the frames the
	// peer sends after it reads our Hello are not charged to the pre-authentication
	// read budget.
	if t != nil {
		t.authenticated()
	}

	l.peers.ObserveAlias(fp, hello.GetAlias())
	l.peers.ObservePeerAddresses(fp, addrsFromPB(hello.GetAdvertisedAddresses()))

	nonce, err := l.nonce()
	if err != nil {
		l.logger.Error("link: cannot generate a nonce", "peer", fp, "error", err)
		c.closeAsync(FailProtocol)
		return nil, false
	}
	ctx, release := l.timerCtx(l.helloTimeout)
	sendErr := c.sendDirect(ctx, encodeHello(l.protocolVersion, l.settings.Alias(), nonce, l.settings.Advertised()))
	release()
	if sendErr != nil {
		c.closeAsync(FailProtocol)
		return nil, false
	}

	if l.afterHelloSent != nil {
		l.afterHelloSent()
	}

	salt := joinSalt(hello.GetNonce(), nonce)

	c.role = role
	delivered, ok := l.install(fp, role, c, salt, gen)
	if !ok {
		c.closeAsync(FailConnectionLost)
		return nil, false
	}
	restorePhase = false
	l.finishInboundHandshake(fp, mark)
	return delivered, true
}

// openerHandshake exchanges Hello frames on a connection this side opened
// whose fingerprint was already checked, whichever this side's role. On a
// version mismatch it sends Reject through rejectAndLinger, which owns the
// close; on every other failure the caller closes the connection.
func (l *Link) openerHandshake(c *conn) (salt []byte, failure FailReason, peerVersion uint32, err error) {
	fp := c.id.fp

	nonce, err := l.nonce()
	if err != nil {
		return nil, FailProtocol, 0, err
	}

	ctx, release := l.timerCtx(l.helloTimeout)
	defer release()
	if sendErr := c.sendDirect(ctx, encodeHelloFrom(l.protocolVersion, l.settings.Alias(), nonce, l.settings.Advertised(), c.role == pairing.RoleAcceptor)); sendErr != nil {
		return nil, FailConnectionLost, 0, sendErr
	}

	f, err := c.recv(ctx)
	if err != nil {
		return nil, FailConnectionLost, 0, err
	}

	switch f.GetKind() {
	case linkpb.KindReject:
		reason, fromAcceptor, decodeErr := decodeRejectFrame(f)
		if decodeErr != nil {
			return nil, FailProtocol, 0, decodeErr
		}
		return nil, failFromReject(reason, fromAcceptor, c.role), 0, fmt.Errorf("the peer rejected the link: %v", reason)

	case linkpb.KindHello:
		hello, decodeErr := decodeHello(f)
		if decodeErr != nil {
			return nil, FailProtocol, 0, decodeErr
		}
		if hello.GetProtocolVersion() != l.protocolVersion {
			l.logVersionMismatch(fp, hello.GetProtocolVersion())
			// Go through the linger: a send returns once the frame is buffered,
			// not when it reaches the wire, so closing right away can drop the
			// Reject.
			l.rejectAndLinger(c, linkpb.RejectReason_REJECT_REASON_PROTOCOL_VERSION_INCOMPATIBLE)
			return nil, FailVersionIncompatible, hello.GetProtocolVersion(),
				fmt.Errorf("the peer protocol version is %d, want %d", hello.GetProtocolVersion(), l.protocolVersion)
		}
		// The peer's address list must reach the peer table before the
		// link-establishment notification, or a later dial uses the stale list.
		l.peers.ObserveAlias(fp, hello.GetAlias())
		l.peers.ObservePeerAddresses(fp, addrsFromPB(hello.GetAdvertisedAddresses()))
		return joinSalt(nonce, hello.GetNonce()), FailNone, 0, nil

	default:
		return nil, FailProtocol, 0, fmt.Errorf("%w: unexpected handshake frame kind %d", errMalformed, f.GetKind())
	}
}
