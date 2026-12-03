package relay

import (
	"crypto/rand"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
)

// joinIDLength is the length of a join id, 16 random bytes.
const joinIDLength = 16

// handleDial serves a Dial request on an authenticated leg: the dialer's
// attempt rate and relayed connections, the target registration, the target's
// relayed connections and the relay-wide total, then the join offer.
func (s *server) handleDial(l *leg, hello *relaypb.ClientHello) {
	dial := hello.GetDial()
	cfg := s.cfg.Load()
	dialer := l.key.owner.User
	dialerLimits := cfg.limitsFor(dialer)
	now := s.clock()

	join := &pendingJoin{
		dialLeg:  l,
		deadline: l.acceptedAt.Add(cfg.handshakeTimeout),
	}

	s.keys.mu.Lock()
	if l.closed {
		s.keys.mu.Unlock()
		return
	}
	l.rendezvousID = dial.GetRendezvousId()
	allowed, retryAfter := s.limits.admitAttempt(now, dialer, dialerLimits.attemptsPerMinute)
	if !allowed {
		s.keys.mu.Unlock()
		l.refuseRetry(relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, retryAfter)
		return
	}
	if s.limits.user(dialer).relayedConnections >= dialerLimits.relayedConnections {
		s.keys.mu.Unlock()
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT)
		return
	}
	target := s.registrations[dial.GetRendezvousId()]
	if target == nil {
		s.keys.mu.Unlock()
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED)
		return
	}
	targetLimits := cfg.limitsFor(target.user)
	if s.limits.user(target.user).relayedConnections >= targetLimits.relayedConnections ||
		s.limits.full(cfg.maxConnections) {
		s.keys.mu.Unlock()
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE)
		return
	}
	joinID := make([]byte, joinIDLength)
	if _, err := rand.Read(joinID); err != nil {
		s.keys.mu.Unlock()
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE)
		return
	}
	join.joinID = joinID
	join.target = target
	join.done = make(chan struct{})
	s.joins[string(joinID)] = join
	l.join = join
	s.limits.user(dialer).relayedConnections++
	if target.user != dialer {
		s.limits.user(target.user).relayedConnections++
	}
	s.keys.mu.Unlock()

	if s.beforeJoinOffer != nil {
		s.beforeJoinOffer(l, target.leg)
	}

	// The join offer's write and the wait for the registration leg's writer are
	// both bounded by the dial leg's handshake deadline, so an unresponsive
	// target cannot hold the dial past it.
	offer := &relaypb.ServerMessage{
		Message: &relaypb.ServerMessage_JoinOffer{JoinOffer: &relaypb.JoinOffer{JoinId: joinID}},
	}
	if !target.leg.lockWriter(join.deadline) {
		if s.dropJoin(join) {
			l.refuseWith(relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE, 0, closeHandshakeTimeout)
		}
		return
	}
	err := target.leg.writeFrameLocked(offer, join.deadline)
	target.leg.unlockWriter()
	if err != nil {
		if s.dropJoin(join) {
			l.refuseWith(relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE, 0, s.joinOfferCloseReason(err))
		}
		return
	}

	timer := time.NewTimer(time.Until(join.deadline))
	defer timer.Stop()
	select {
	case <-join.done:
		return
	case <-timer.C:
		if s.dropJoin(join) {
			l.refuseWith(relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE, 0, closeHandshakeTimeout)
		}
	case <-s.ctx.Done():
		if s.dropJoin(join) {
			l.markRefused()
			l.closeWith(closeRelayStopping)
		}
	}
}

// joinOfferCloseReason names why a dial leg whose join offer could not be
// written is closed: the relay stopped, the write reached the handshake
// deadline, or the target's connection failed.
func (s *server) joinOfferCloseReason(err error) string {
	if s.ctx.Err() != nil {
		return closeRelayStopping
	}
	if isTimeout(err) {
		return closeHandshakeTimeout
	}
	return refusedCloseReason(relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE)
}

// dropJoin removes a still-pending join and its counts. It reports whether the
// join was still pending.
func (s *server) dropJoin(join *pendingJoin) bool {
	s.keys.mu.Lock()
	defer s.keys.mu.Unlock()
	if s.joins[string(join.joinID)] != join {
		return false
	}
	delete(s.joins, string(join.joinID))
	if join.dialLeg.join == join {
		join.dialLeg.join = nil
	}
	s.limits.user(join.dialLeg.key.owner.User).relayedConnections--
	if join.target.user != join.dialLeg.key.owner.User {
		s.limits.user(join.target.user).relayedConnections--
	}
	return true
}

// handleAccept serves an Accept request on an authenticated leg: it must carry
// a pending join of a registration of the same relay user, after which the two
// legs are joined and spliced.
func (s *server) handleAccept(l *leg, hello *relaypb.ClientHello) {
	accept := hello.GetAccept()
	if len(accept.GetJoinId()) != joinIDLength {
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST)
		return
	}

	s.keys.mu.Lock()
	if l.closed {
		s.keys.mu.Unlock()
		return
	}
	join := s.joins[string(accept.GetJoinId())]
	if join == nil {
		s.keys.mu.Unlock()
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED)
		return
	}
	if join.target.user != l.key.owner.User {
		s.keys.mu.Unlock()
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST)
		return
	}
	if _, ok := s.keys.conns[join.dialLeg]; !ok {
		// A key set swap removed the dial leg and its sweep has not closed it
		// yet; the join cannot complete, so it is expired to this accept leg.
		s.keys.mu.Unlock()
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED)
		return
	}
	if _, ok := s.keys.conns[l]; !ok {
		// The sweep that invalidated this accept leg's key closes it.
		s.keys.mu.Unlock()
		return
	}
	delete(s.joins, string(accept.GetJoinId()))
	if join.dialLeg.join == join {
		join.dialLeg.join = nil
	}
	rc := &relayedConn{
		dialLeg:      join.dialLeg,
		acceptLeg:    l,
		dialerUser:   join.dialLeg.key.owner.User,
		targetUser:   join.target.user,
		rendezvousID: join.target.rendezvousID,
	}
	s.relayed[rc] = struct{}{}
	join.dialLeg.relayed = rc
	l.relayed = rc
	// The join replaces its two legs in the key state with the relayed
	// connection, so a key sweep closes it once and logs one relayed line.
	s.keys.forgetLocked(join.dialLeg)
	s.keys.forgetLocked(l)
	s.keys.addLocked(rc, join.dialLeg.key, l.key)
	close(join.done)
	s.keys.mu.Unlock()

	joined := &relaypb.ServerMessage{
		Message: &relaypb.ServerMessage_Joined{Joined: &relaypb.Joined{}},
	}
	_ = join.dialLeg.writeMessage(joined)
	_ = l.writeMessage(joined)
	s.startSplice(rc)
}
