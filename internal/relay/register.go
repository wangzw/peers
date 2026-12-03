package relay

import (
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relayaddr"
)

// handleRegister serves a Register request on an authenticated leg: the attempt
// rate, the id derived from the key and the signature over this leg's exported
// keying material, the registration limit, supersession, then the keepalive.
func (s *server) handleRegister(l *leg, hello *relaypb.ClientHello) {
	reg := hello.GetRegister()
	cfg := s.cfg.Load()
	limits := cfg.limitsFor(l.key.owner.User)
	now := s.clock()

	s.keys.mu.Lock()
	if l.closed {
		s.keys.mu.Unlock()
		return
	}
	allowed, retryAfter := s.limits.admitAttempt(now, l.key.owner.User, limits.attemptsPerMinute)
	s.keys.mu.Unlock()
	if !allowed {
		l.refuseRetry(relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, retryAfter)
		return
	}

	if !validRegistration(l, reg) {
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_BAD_REGISTRATION)
		return
	}

	// Hold the leg's writer from before the registration becomes visible until
	// Registered is written, so that a dial cannot send JoinOffer first.
	l.lockWriter(time.Time{})
	installed, old := s.installRegistration(l, reg, cfg)
	if !installed {
		l.unlockWriter()
		l.refuse(relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT)
		return
	}
	if s.beforeRegistered != nil {
		s.beforeRegistered(l)
	}
	err := l.writeFrameLocked(&relaypb.ServerMessage{
		Message: &relaypb.ServerMessage_Registered{Registered: &relaypb.Registered{}},
	}, l.acceptedAt.Add(cfg.handshakeTimeout))
	l.unlockWriter()
	if err != nil {
		s.rollbackRegistration(l.registration, old)
		l.closeWith(l.unblockedReason())
		return
	}
	if old != nil {
		s.supersede(old)
	}

	l.keepalive()
}

// validRegistration checks that the public key, the rendezvous id and the
// signature all belong together and to this leg.
func validRegistration(l *leg, reg *relaypb.Register) bool {
	if len(reg.GetPublicKey()) != ed25519.PublicKeySize {
		return false
	}
	fp, err := registeringFingerprint(reg.GetPublicKey())
	if err != nil {
		return false
	}
	id, err := relayaddr.ID(reg.GetRelayAddress(), fp)
	if err != nil || id != reg.GetRendezvousId() {
		return false
	}
	state := l.tls.ConnectionState()
	exported, err := state.ExportKeyingMaterial(relaypb.ExporterLabel, nil, relaypb.ExporterLength)
	if err != nil {
		return false
	}
	statement := relaypb.RegistrationStatement(exported, reg.GetRelayAddress(), reg.GetRendezvousId())
	return ed25519.Verify(ed25519.PublicKey(reg.GetPublicKey()), statement, reg.GetSignature())
}

// registeringFingerprint returns the fingerprint a Broker's identity key would
// pin: the SHA-256 of the DER SubjectPublicKeyInfo of the Ed25519 key.
func registeringFingerprint(pub []byte) ([32]byte, error) {
	der, err := x509.MarshalPKIXPublicKey(ed25519.PublicKey(pub))
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(der), nil
}

// installRegistration counts the user's registrations, installs the new
// registration and returns the one it replaced, if any. It reports false when
// the user is at its registration limit. It takes the state mutex and marks the
// replaced leg's close reason superseded under it, so the mark is in place
// before the leg can learn of the supersession.
func (s *server) installRegistration(l *leg, reg *relaypb.Register, cfg *Config) (bool, *registration) {
	id := reg.GetRendezvousId()
	user := l.key.owner.User
	s.keys.mu.Lock()
	defer s.keys.mu.Unlock()
	old := s.registrations[id]
	live := s.limits.user(user).registrations
	if old != nil && old.user == user {
		live--
	}
	if live >= cfg.limitsFor(user).registrations {
		return false, nil
	}
	if old != nil {
		s.limits.user(old.user).registrations--
		old.leg.closeReason = closeSuperseded
	}
	s.limits.user(user).registrations++
	nr := &registration{
		rendezvousID: id,
		leg:          l,
		user:         user,
		keyID:        l.key.owner.KeyID,
		publicKey:    append([]byte(nil), reg.GetPublicKey()...),
	}
	s.registrations[id] = nr
	l.registration = nr
	l.rendezvousID = id
	l.kind = connKindRegistration
	return true, old
}

// rollbackRegistration undoes installRegistration when the new leg could not be
// told Registered: the replaced registration takes effect again unless its leg
// has closed, and the new leg stops counting. A replaced leg still open when the
// new registration has left the table is told Superseded instead, since it can
// no longer be restored. It takes the state mutex, then supersedes outside it.
func (s *server) rollbackRegistration(nr, old *registration) {
	s.keys.mu.Lock()
	supersedeOld := old != nil && !old.leg.closed
	if s.registrations[nr.rendezvousID] == nr {
		if u := s.limits.users[nr.user]; u != nil && u.registrations > 0 {
			u.registrations--
		}
		if supersedeOld {
			s.registrations[nr.rendezvousID] = old
			old.leg.closeReason = ""
			s.limits.user(old.user).registrations++
			supersedeOld = false
		} else {
			delete(s.registrations, nr.rendezvousID)
		}
	}
	s.keys.mu.Unlock()
	if supersedeOld {
		s.supersede(old)
	}
}

// supersede tells a replaced registration leg that it was superseded and closes
// it.
func (s *server) supersede(old *registration) {
	_ = old.leg.writeMessage(&relaypb.ServerMessage{
		Message: &relaypb.ServerMessage_Superseded{Superseded: &relaypb.Superseded{}},
	})
	old.leg.closeWith(closeSuperseded)
}

// keepalive reads ClientMessage frames on a registered leg until the leg
// closes, answering each Ping with a Pong. Anything else is a protocol error;
// no Ping within relay.idle_timeout closes the leg.
func (l *leg) keepalive() {
	for {
		_ = l.tls.SetReadDeadline(time.Now().Add(l.srv.cfg.Load().idleTimeout))
		var msg relaypb.ClientMessage
		if err := relaypb.ReadFrame(l.tls, &msg); err != nil {
			l.closeWith(l.readCloseReason(err))
			return
		}
		if msg.GetPing() == nil {
			l.closeWith(closeProtocolError)
			return
		}
		if err := l.writeMessage(&relaypb.ServerMessage{
			Message: &relaypb.ServerMessage_Pong{Pong: &relaypb.Pong{}},
		}); err != nil {
			l.closeWith(l.unblockedReason())
			return
		}
	}
}

// readCloseReason names why a frame read on an authenticated leg failed: an
// idle deadline, the relay stopping, the peer closing, or a protocol error.
func (l *leg) readCloseReason(err error) string {
	if isTimeout(err) {
		return closeIdleTimeout
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) {
		return l.unblockedReason()
	}
	return closeProtocolError
}

// isTimeout reports whether err is a network deadline error.
func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}
