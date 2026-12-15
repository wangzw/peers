package relay

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// bearerCredential returns the bearer credential of an Authorization header
// without checking its form.
func bearerCredential(h http.Header) (string, bool) {
	value := strings.TrimSpace(h.Get("Authorization"))
	scheme, rest, ok := strings.Cut(value, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	return strings.TrimSpace(rest), true
}

// refuseConn answers an accepted upgrade with an HTTP error and closes it.
func refuseConn(conn *relayws.Conn, code relayproto.Code, obj relayproto.ErrorObject) {
	obj.Code = code
	body, _ := json.Marshal(relayproto.ErrorBody{Error: obj})
	header := http.Header{}
	header.Set("Content-Type", "application/json")
	header.Set("Cache-Control", "no-store")
	status := code.Status()
	if status == 0 {
		status = http.StatusBadRequest
	}
	if status == http.StatusUnauthorized {
		header.Set("WWW-Authenticate", `Bearer error="invalid_token"`)
	}
	_ = conn.Refuse(status, header, body)
}

// handleConnect answers GET /v2/connect.
func (c *reqContext) handleConnect() {
	credential, ok := bearerCredential(c.r.Header)
	if !ok || !relayproto.ValidToken(credential) {
		c.refuse(relayproto.CodeTokenInvalid, relayproto.ErrorObject{Message: "no usable data-connection token was presented"})
		return
	}
	parsed, err := parseToken(credential)
	if err != nil {
		c.reason = reasonTokenInvalid
		c.refuse(relayproto.CodeTokenInvalid, relayproto.ErrorObject{Message: "the token is of the wrong form"})
		return
	}
	s := c.s
	now := s.clock.Now()
	s.ledger.mu.Lock()
	d := s.dials[parsed.dialID]
	user, keyID := "", ""
	used := false
	if d != nil {
		switch parsed.side {
		case tokenDialer:
			user, keyID = d.dialerUser, d.dialerKeyID
			used = d.dialerConn != nil
		case tokenTarget:
			if d.accepted {
				user, keyID = d.targetUser, d.acceptingKeyID
				used = d.targetConn != nil
			}
		}
	}
	s.ledger.mu.Unlock()
	if d == nil || user == "" || !parsed.verify(s.macKey, user, keyID) {
		c.reason = reasonTokenInvalid
		c.refuse(relayproto.CodeTokenInvalid, relayproto.ErrorObject{Message: "the token names no dial or does not verify"})
		return
	}
	// The token names its dial and so its relay user, which a refusal of an
	// expired or used token records.
	c.user, c.keyID = user, keyID
	if !now.Before(parsed.expiry) {
		c.reason = reasonTokenInvalid
		c.noteRefusal(relayproto.CodeTokenExpired, "", "", "")
		c.refuse(relayproto.CodeTokenExpired, relayproto.ErrorObject{Message: "the token has expired"})
		return
	}
	// The slot is checked before the upgrade, so a request that is not an
	// upgrade still learns token_used rather than bad_request.
	if used {
		c.noteRefusal(relayproto.CodeTokenUsed, "", "", "")
		c.refuse(relayproto.CodeTokenUsed, relayproto.ErrorObject{Message: "the token's slot is already taken"})
		return
	}
	c.authenticated = true
	if c.tracked != nil {
		s.admission.authenticated(c.tracked)
	}
	conn, err := relayws.Accept(c.w, c.r, relayws.ServerOptions{Subprotocol: relayproto.Subprotocol})
	if err != nil {
		// A data connection carries exactly one upgrade request, so a request
		// that does not upgrade closes the connection after its answer.
		c.w.Header().Set("Connection", "close")
		c.reason = reasonBadRequest
		c.refuse(relayproto.CodeBadRequest, relayproto.ErrorObject{Message: "the request is not a WebSocket upgrade with the relay's subprotocol"})
		return
	}
	c.runDataConnection(conn, parsed)
}

// runDataConnection takes the dial's slot for the token's side and waits for
// its pair.
func (c *reqContext) runDataConnection(conn *relayws.Conn, parsed parsedToken) {
	s := c.s
	session, running := s.sessions.enter(func() { _ = conn.Close() })
	if !running {
		refuseConn(conn, relayproto.CodeRelayStopping, relayproto.ErrorObject{Message: "the relay is stopping"})
		return
	}
	defer s.sessions.leave(session)
	cfg := s.config()
	s.ledger.mu.Lock()
	d := s.dials[parsed.dialID]
	if d == nil || d.ended {
		s.ledger.mu.Unlock()
		refuseConn(conn, relayproto.CodeTokenInvalid, relayproto.ErrorObject{Message: "the dial has ended"})
		return
	}
	if parsed.side == tokenDialer {
		if d.dialerConn != nil {
			s.ledger.mu.Unlock()
			c.noteRefusal(relayproto.CodeTokenUsed, "", "", "")
			refuseConn(conn, relayproto.CodeTokenUsed, relayproto.ErrorObject{Message: "the token's slot is already taken"})
			return
		}
		d.dialerConn = conn
		d.dialerClient = c.cl
	} else {
		if d.targetConn != nil {
			s.ledger.mu.Unlock()
			c.noteRefusal(relayproto.CodeTokenUsed, "", "", "")
			refuseConn(conn, relayproto.CodeTokenUsed, relayproto.ErrorObject{Message: "the token's slot is already taken"})
			return
		}
		d.targetConn = conn
		d.targetClient = c.cl
	}
	d.arrivals++
	second := d.arrivals == 2
	var ctx context.Context
	var spliceRefusal refusal
	if second {
		if ref := s.ledger.splice(d.reservation); !ref.ok() {
			d.failed = true
			d.ended = true
			spliceRefusal = ref
			limit := relayproto.LimitRelayedConnections
			if ref.limit == limitQuota {
				limit = relayproto.LimitQuota
			}
			s.refuseDialOnRegistrationLocked(d.reg, limit, d.dialerTag)
			s.ledger.release(d.reservation)
			delete(s.dials, d.id)
		} else {
			d.paired = true
			s.meter.active(d.targetUser)
			// The pair's context and cancel are created in the same critical
			// section that marks it paired, so revocation and Shutdown reach it
			// from the moment it is paired, including while the 101s are written.
			ctx, d.cancel = context.WithCancelCause(context.Background())
		}
		close(d.pairCh)
		close(d.pairSignal)
	}
	dialerConn, targetConn := d.dialerConn, d.targetConn
	failed := d.failed
	s.ledger.mu.Unlock()

	if spliceRefusal.quotaUser != "" {
		s.handleQuotaExhausted(spliceRefusal.quotaUser, spliceRefusal.quota, spliceRefusal.quotaResetsAt, spliceRefusal.quotaEmit, !spliceRefusal.quotaPending)
	}
	if !second {
		c.waitPair(d, conn, cfg)
		return
	}
	if failed {
		message := "the target relay user holds the most relayed connections it may"
		if spliceRefusal.limit == limitQuota {
			message = "the target relay user's traffic quota is used up"
		}
		refuseConn(dialerConn, relayproto.CodeTargetUnavailable, relayproto.ErrorObject{
			Message: message,
			Cause:   relayproto.CauseTargetBusy,
		})
		refuseConn(targetConn, relayproto.CodeTargetUnavailable, relayproto.ErrorObject{
			Message: message,
			Cause:   relayproto.CauseTargetBusy,
		})
		s.emitDialFailed(d, "target_busy")
		return
	}
	// Shutdown that ran before this dial stored its cancel could not reach it.
	// Cancel it now so forwarding does not outlive Shutdown.
	if s.isStopped() {
		d.cancel(causeRelayStopping)
	}
	if err := dialerConn.Complete(); err != nil {
		_ = targetConn.Close()
		s.completeFailed(d)
		return
	}
	if err := targetConn.Complete(); err != nil {
		_ = dialerConn.Close()
		s.completeFailed(d)
		return
	}
	s.forwardPair(d, ctx, dialerConn, targetConn)
}

// waitPair holds one data connection until its peer arrives or it times out.
func (c *reqContext) waitPair(d *dial, conn *relayws.Conn, cfg Config) {
	timer := c.s.clock.NewTimer(cfg.PairTimeout)
	defer timer.Stop()
	select {
	case <-d.pairCh:
		return
	case <-d.endCh:
		refuseConn(conn, relayproto.CodeTokenInvalid, relayproto.ErrorObject{Message: "a key of the dial is no longer valid"})
	case <-timer.C():
		c.abortPair(d, conn, relayproto.CodePairTimeout, "pair_timeout")
	case <-c.r.Context().Done():
		c.abortPair(d, conn, "", relayproto.ReasonDialerGone)
	case <-c.s.stopCh:
		c.abortPair(d, conn, relayproto.CodeRelayStopping, "relay_stopping")
	}
}

// abortPair ends a dial whose first data connection was not joined in time.
func (c *reqContext) abortPair(d *dial, conn *relayws.Conn, code relayproto.Code, reason string) {
	s := c.s
	s.ledger.mu.Lock()
	if d.arrivals >= 2 {
		// The pair took both data connections, so forwardPair owns this one.
		s.ledger.mu.Unlock()
		return
	}
	if d.ended {
		// The dial ended by another path; this connection is still ours to
		// answer or close, or it would keep its slot until the peer goes away.
		s.ledger.mu.Unlock()
		if code == "" {
			_ = conn.Close()
		} else {
			refuseConn(conn, code, relayproto.ErrorObject{Message: "the other data connection did not arrive"})
		}
		return
	}
	d.ended = true
	s.ledger.release(d.reservation)
	delete(s.dials, d.id)
	close(d.pairSignal)
	s.ledger.mu.Unlock()
	if code == "" {
		_ = conn.Close()
	} else {
		refuseConn(conn, code, relayproto.ErrorObject{Message: "the other data connection did not arrive"})
	}
	s.emitDialFailed(d, reason)
}

// completeFailed ends a dial whose 101 could not be written on both sides.
func (s *Server) completeFailed(d *dial) {
	s.ledger.mu.Lock()
	if d.ended {
		s.ledger.mu.Unlock()
		return
	}
	d.ended = true
	s.ledger.release(d.reservation)
	delete(s.dials, d.id)
	s.ledger.mu.Unlock()
	s.emitDialFailed(d, relayproto.ReasonDialerGone)
}

// forwardPair forwards a relayed connection and reports it closed. Its context
// and cancel were created when the pair was formed, so revocation and Shutdown
// reach it even while the 101s are being written.
func (s *Server) forwardPair(d *dial, ctx context.Context, dialerConn, targetConn *relayws.Conn) {
	defer d.cancel(nil)

	sides := sideInfo{
		dialerUser:  d.dialerUser,
		targetUser:  d.targetUser,
		purpose:     d.purpose,
		idleTimeout: func() time.Duration { return s.config().IdleTimeout },
		timeScale:   s.timeScale,
	}
	result := forward(ctx, newWSDataConn(dialerConn), newWSDataConn(targetConn), sides, s.ledger, s.meter)

	now := s.clock.Now()
	s.emit(RelayedConnectionClosed{
		DialID:          d.id,
		DialerUser:      d.dialerUser,
		DialerKeyID:     d.dialerKeyID,
		TargetUser:      d.targetUser,
		TargetKeyID:     d.acceptingKeyID,
		RendezvousID:    d.rendezvousID,
		DialerClient:    d.dialerClient,
		TargetClient:    d.targetClient,
		DialerProtocol:  relayproto.ProtocolWebSocket,
		TargetProtocol:  relayproto.ProtocolWebSocket,
		BytesFromDialer: result.fromDialer,
		BytesFromTarget: result.fromTarget,
		Duration:        now.Sub(d.created),
		Throttled:       result.throttled,
		CloseReason:     result.cause.String(),
	})
	s.ledger.mu.Lock()
	if !d.ended {
		d.ended = true
		s.ledger.release(d.reservation)
		delete(s.dials, d.id)
	}
	s.ledger.mu.Unlock()
}

// emitDialFailed reports a dial that never reached forwarding.
func (s *Server) emitDialFailed(d *dial, reason string) {
	s.emit(s.dialFailedEvent(d, reason))
}

// dialFailedEvent builds the dial failed line. DialerClient is the address the
// dial request came from, which exists before any data connection does.
func (s *Server) dialFailedEvent(d *dial, reason string) DialFailed {
	return DialFailed{
		DialID:       d.id,
		DialerUser:   d.dialerUser,
		DialerKeyID:  d.dialerKeyID,
		TargetUser:   d.targetUser,
		RendezvousID: d.rendezvousID,
		DialerClient: d.client,
		Duration:     s.clock.Now().Sub(d.created),
		CloseReason:  reason,
	}
}

// watchTokenLifetime ends an accepted dial whose data connections never arrive.
func (s *Server) watchTokenLifetime(d *dial, lifetime time.Duration) {
	timer := s.clock.NewTimer(lifetime)
	defer timer.Stop()
	select {
	case <-d.pairSignal:
		return
	case <-timer.C():
	}
	s.ledger.mu.Lock()
	if d.ended || d.arrivals > 0 || d.paired {
		s.ledger.mu.Unlock()
		return
	}
	d.ended = true
	s.ledger.release(d.reservation)
	delete(s.dials, d.id)
	close(d.pairSignal)
	s.ledger.mu.Unlock()
	s.emitDialFailed(d, "token_lifetime")
}
