package relayserver

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/wangzw/peers/relayproto"
	"github.com/wangzw/peers/relayws"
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
	if d != nil {
		switch parsed.purpose {
		case tokenDialer:
			user, keyID = d.dialerUser, d.dialerKeyID
		case tokenTarget:
			if d.accepted {
				user, keyID = d.targetUser, d.acceptingKeyID
			}
		}
	}
	s.ledger.mu.Unlock()
	if d == nil || user == "" || !parsed.verify(s.macKey, user, keyID) {
		c.reason = reasonTokenInvalid
		c.refuse(relayproto.CodeTokenInvalid, relayproto.ErrorObject{Message: "the token names no dial or does not verify"})
		return
	}
	if !now.Before(parsed.expiry) {
		c.reason = reasonTokenInvalid
		c.refuse(relayproto.CodeTokenExpired, relayproto.ErrorObject{Message: "the token has expired"})
		return
	}
	c.authenticated = true
	if c.tracked != nil {
		s.admission.authenticated(c.tracked)
	}
	conn, err := relayws.Accept(c.w, c.r, relayws.ServerOptions{Subprotocol: relayproto.Subprotocol})
	if err != nil {
		c.refuse(relayproto.CodeBadRequest, relayproto.ErrorObject{Message: "the request is not a WebSocket upgrade with the relay's subprotocol"})
		return
	}
	c.runDataConnection(conn, parsed)
}

// runDataConnection takes the dial's slot for the token's purpose and waits for
// its pair.
func (c *reqContext) runDataConnection(conn *relayws.Conn, parsed parsedToken) {
	s := c.s
	cfg := s.config()
	s.ledger.mu.Lock()
	d := s.dials[parsed.dialID]
	if d == nil || d.ended {
		s.ledger.mu.Unlock()
		refuseConn(conn, relayproto.CodeTokenInvalid, relayproto.ErrorObject{Message: "the dial has ended"})
		return
	}
	if parsed.purpose == tokenDialer {
		if d.dialerConn != nil {
			s.ledger.mu.Unlock()
			refuseConn(conn, relayproto.CodeTokenUsed, relayproto.ErrorObject{Message: "the token's slot is already taken"})
			return
		}
		d.dialerConn = conn
		d.dialerClient = c.cl
	} else {
		if d.targetConn != nil {
			s.ledger.mu.Unlock()
			refuseConn(conn, relayproto.CodeTokenUsed, relayproto.ErrorObject{Message: "the token's slot is already taken"})
			return
		}
		d.targetConn = conn
		d.targetClient = c.cl
	}
	d.arrivals++
	second := d.arrivals == 2
	if second {
		if ref := s.ledger.splice(d.reservation); !ref.ok() {
			d.failed = true
			s.refuseDialOnRegistrationLocked(d.reg, relayproto.LimitRelayedConnections, d.dialerTag)
			s.ledger.release(d.reservation)
			delete(s.dials, d.id)
		} else {
			d.paired = true
			s.meter.active(d.targetUser)
		}
		close(d.pairCh)
		close(d.pairSignal)
	}
	dialerConn, targetConn := d.dialerConn, d.targetConn
	failed := d.failed
	s.ledger.mu.Unlock()

	if !second {
		c.waitPair(d, conn, cfg)
		return
	}
	if failed {
		refuseConn(dialerConn, relayproto.CodeTargetUnavailable, relayproto.ErrorObject{
			Message: "the target relay user holds the most relayed connections it may",
			Cause:   relayproto.CauseTargetBusy,
		})
		refuseConn(targetConn, relayproto.CodeTargetUnavailable, relayproto.ErrorObject{
			Message: "the target relay user holds the most relayed connections it may",
			Cause:   relayproto.CauseTargetBusy,
		})
		s.emitDialFailed(d, "target_busy")
		return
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
	s.forwardPair(d, dialerConn, targetConn)
}

// waitPair holds one data connection until its peer arrives or it times out.
func (c *reqContext) waitPair(d *dial, conn *relayws.Conn, cfg Config) {
	timer := c.s.clock.NewTimer(cfg.PairTimeout)
	defer timer.Stop()
	select {
	case <-d.pairCh:
		return
	case <-timer.C():
		c.abortPair(d, conn, relayproto.CodePairTimeout, "pair_timeout")
	case <-c.r.Context().Done():
		c.abortPair(d, conn, "", "peer_closed")
	case <-c.s.stopCh:
		c.abortPair(d, conn, relayproto.CodeRelayStopping, "relay_stopping")
	}
}

// abortPair ends a dial whose first data connection was not joined in time.
func (c *reqContext) abortPair(d *dial, conn *relayws.Conn, code relayproto.Code, reason string) {
	s := c.s
	s.ledger.mu.Lock()
	if d.ended || d.arrivals >= 2 {
		s.ledger.mu.Unlock()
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
	s.emitDialFailed(d, "peer_closed")
}

// forwardPair forwards a relayed connection and reports it closed.
func (s *Server) forwardPair(d *dial, dialerConn, targetConn *relayws.Conn) {
	ctx, cancel := context.WithCancelCause(context.Background())
	s.ledger.mu.Lock()
	d.cancel = cancel
	s.ledger.mu.Unlock()
	defer cancel(nil)

	sides := sideInfo{
		dialerUser:  d.dialerUser,
		targetUser:  d.targetUser,
		idleTimeout: func() time.Duration { return s.config().IdleTimeout },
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
