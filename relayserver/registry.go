package relayserver

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/netip"
	"time"

	"github.com/wangzw/peers/relayaddr"
	"github.com/wangzw/peers/relayproto"
)

// Registration close reasons reported by RegistrationClosed.
const (
	regStreamClosed     = "stream_closed"
	regKeepaliveTimeout = "keepalive_timeout"
	regWriteTimeout     = "write_timeout"
	regSuperseded       = "superseded"
	regKeyInvalid       = "key_invalid"
	regRelayStopping    = "relay_stopping"
)

// keepaliveSpacing is the least time between two keepalives that reset the
// registration timeout.
const keepaliveSpacing = 5 * time.Second

// registration is one live registration, holding its event stream.
type registration struct {
	id           string
	rendezvousID string
	user         string
	keyID        string
	keyHash      [32]byte
	client       netip.Addr
	created      time.Time
	heartbeat    time.Duration
	timeout      time.Duration

	queue     chan streamEvent
	keepalive chan struct{}
	done      chan struct{}

	// guarded by ledger.mu
	stopped       bool
	superseded    bool
	closeReason   string
	lastKeepalive time.Time
	dialsNotified int
}

// streamEvent is one event queued for a registration stream.
type streamEvent struct {
	name   string
	data   any
	closes bool
	reason string
}

// send queues an event without blocking, reporting false when the queue is full.
func (r *registration) send(ev streamEvent) bool {
	select {
	case r.queue <- ev:
		return true
	default:
		return false
	}
}

// handleRegistrations answers POST /v2/registrations.
func (c *reqContext) handleRegistrations() {
	body, tooLarge, err := readLimitedBody(c.r, requestBodyLimit)
	if err != nil {
		c.noteRefusal(relayproto.CodeBadRendezvousID, "", "", "")
		c.refuse(relayproto.CodeBadRendezvousID, relayproto.ErrorObject{Message: "the body could not be read"})
		return
	}
	if tooLarge {
		c.refuse(relayproto.CodeRequestTooLarge, relayproto.ErrorObject{Message: "the request body is over 4 KiB"})
		return
	}
	var req relayproto.RegistrationRequest
	if err := json.Unmarshal(body, &req); err != nil || !relayproto.ValidRendezvousID(req.RendezvousID) {
		c.noteRefusal(relayproto.CodeBadRendezvousID, "", "", "")
		c.refuse(relayproto.CodeBadRendezvousID, relayproto.ErrorObject{Message: "the rendezvous id is missing or of the wrong form"})
		return
	}
	cfg := c.s.config()

	c.s.ledger.mu.Lock()
	attempt := c.s.ledger.attempt(c.user)
	c.s.ledger.mu.Unlock()
	if !attempt.ok() {
		c.refuseLedger(attempt, req.RendezvousID)
		return
	}

	if req.Address != cfg.Address {
		c.noteRefusal(relayproto.CodeAddressMismatch, "", "", "")
		c.refuse(relayproto.CodeAddressMismatch, relayproto.ErrorObject{
			Message:          "the registration names another relay address",
			CanonicalAddress: cfg.Address,
		})
		return
	}

	nonceBytes, ok := decodeNonce(req.Nonce)
	if !ok {
		c.refuse(relayproto.CodeNonceInvalid, relayproto.ErrorObject{Message: "the nonce is of the wrong form"})
		return
	}
	now := c.s.clock.Now()
	c.s.ledger.mu.Lock()
	entry := c.s.nonces[req.Nonce]
	valid := entry != nil && entry.user == c.user && !entry.used && now.Before(entry.expires)
	if valid {
		entry.used = true
	}
	c.s.ledger.mu.Unlock()
	if !valid {
		c.refuse(relayproto.CodeNonceInvalid, relayproto.ErrorObject{Message: "the nonce is unknown, expired or used"})
		return
	}

	publicKey, err := base64.RawURLEncoding.DecodeString(req.PublicKey)
	if err != nil || relayproto.CheckPublicKey(publicKey) != nil {
		c.refuseBadRegistration(relayproto.DetailPublicKey)
		return
	}
	fingerprint := relayproto.Fingerprint(ed25519.PublicKey(publicKey))
	derived, derr := relayaddr.ID(cfg.Address, fingerprint)
	if derr != nil || derived != req.RendezvousID {
		c.refuseBadRegistration(relayproto.DetailRendezvousID)
		return
	}
	signature, err := base64.RawURLEncoding.DecodeString(req.Signature)
	if err != nil || len(signature) != ed25519.SignatureSize {
		c.refuseBadRegistration(relayproto.DetailSignature)
		return
	}
	statement := relayproto.RegistrationStatement(nonceBytes, cfg.Address, req.RendezvousID)
	if !ed25519.Verify(ed25519.PublicKey(publicKey), statement, signature) {
		c.refuseBadRegistration(relayproto.DetailSignature)
		return
	}

	reg, err := c.s.newRegistration(c.user, c.keyID, c.keyHash, req.RendezvousID, c.cl)
	if err != nil {
		c.refuse(relayproto.CodeBadRequest, relayproto.ErrorObject{Message: "the registration id could not be generated"})
		return
	}

	// The registration is installed and its timers are armed before `registered`
	// is written, so a keepalive or a dial the client sends right after reading
	// the event finds it. No lock is held across the write.
	heartbeat := c.s.clock.NewTimer(reg.heartbeat)
	timeout := c.s.clock.NewTimer(reg.timeout)
	c.s.ledger.mu.Lock()
	existing := c.s.regsByRendezvous[req.RendezvousID]
	takesOver := existing != nil && !existing.stopped
	limit := c.s.ledger.addRegistration(c.user, takesOver)
	if limit.ok() {
		c.s.regsByID[reg.id] = reg
		c.s.regsByRendezvous[req.RendezvousID] = reg
	}
	c.s.ledger.mu.Unlock()
	if !limit.ok() {
		heartbeat.Stop()
		timeout.Stop()
		c.refuseLedger(limit, req.RendezvousID)
		return
	}

	if err := c.s.writeRegistered(c, reg, cfg.StreamWriteTimeout); err != nil {
		c.s.dropRegistration(reg, existing, takesOver)
		heartbeat.Stop()
		timeout.Stop()
		return
	}

	c.s.ledger.mu.Lock()
	old := existing
	if old != nil && old.stopped {
		old = nil
	}
	c.s.ledger.mu.Unlock()
	if old != nil {
		c.s.supersede(old)
	}
	c.s.runRegistration(c, reg, heartbeat, timeout)
}

// dropRegistration removes a registration whose registered event could not be
// written, restores the one it replaced and releases the count it took. When a
// third registration has already taken over, the one this registration
// replaced cannot be restored, so it is superseded now rather than left as an
// orphan.
func (s *Server) dropRegistration(reg, old *registration, tookOver bool) {
	var orphan *registration
	s.ledger.mu.Lock()
	if s.regsByID[reg.id] == reg {
		delete(s.regsByID, reg.id)
	}
	current := s.regsByRendezvous[reg.rendezvousID]
	restore := old != nil && !old.stopped && (current == reg || current == nil)
	if current == reg || current == nil {
		if restore {
			s.regsByRendezvous[reg.rendezvousID] = old
		} else {
			delete(s.regsByRendezvous, reg.rendezvousID)
		}
	}
	if !restore && old != nil && !old.stopped && current != nil && current != reg {
		orphan = old
	}
	if !tookOver {
		s.ledger.endRegistration(reg.user)
	}
	s.ledger.mu.Unlock()
	if orphan != nil {
		s.supersede(orphan)
	}
}

// refuseBadRegistration refuses a bad registration with its detail.
func (c *reqContext) refuseBadRegistration(detail string) {
	c.noteRefusal(relayproto.CodeBadRegistration, "", "", "")
	c.refuse(relayproto.CodeBadRegistration, relayproto.ErrorObject{
		Message: "the registration is not valid",
		Detail:  detail,
	})
}

// handleKeepalive answers POST /v2/registrations/{registration_id}/keepalive.
func (c *reqContext) handleKeepalive(id string) {
	if _, ok := c.readRequestBody(); !ok {
		return
	}
	now := c.s.clock.Now()
	c.s.ledger.mu.Lock()
	reg := c.s.regsByID[id]
	live := reg != nil && !reg.stopped && reg.user == c.user
	ignored := false
	if live {
		if now.Sub(reg.lastKeepalive) < keepaliveSpacing {
			ignored = true
		} else {
			reg.lastKeepalive = now
		}
	}
	c.s.ledger.mu.Unlock()
	if !live {
		c.refuse(relayproto.CodeRegistrationNotFound, relayproto.ErrorObject{Message: "no such registration"})
		return
	}
	if !ignored {
		select {
		case reg.keepalive <- struct{}{}:
		default:
		}
	}
	c.w.Header().Set("Cache-Control", "no-store")
	c.w.WriteHeader(http.StatusNoContent)
}

// newRegistration builds a registration with a fresh id.
func (s *Server) newRegistration(user, keyID string, keyHash [32]byte, rendezvousID string, client netip.Addr) (*registration, error) {
	var raw [16]byte
	if _, err := io.ReadFull(s.rand, raw[:]); err != nil {
		return nil, err
	}
	cfg := s.config()
	now := s.clock.Now()
	return &registration{
		id:            base64.RawURLEncoding.EncodeToString(raw[:]),
		rendezvousID:  rendezvousID,
		user:          user,
		keyID:         keyID,
		keyHash:       keyHash,
		client:        client,
		created:       now,
		heartbeat:     cfg.HeartbeatInterval,
		timeout:       cfg.RegistrationTimeout,
		queue:         make(chan streamEvent, 64),
		keepalive:     make(chan struct{}, 1),
		done:          make(chan struct{}),
		lastKeepalive: now,
	}, nil
}

// supersede tells a registration that another took its place.
func (s *Server) supersede(reg *registration) {
	s.ledger.mu.Lock()
	if reg.stopped {
		s.ledger.mu.Unlock()
		return
	}
	reg.superseded = true
	s.ledger.mu.Unlock()
	if !reg.send(streamEvent{name: relayproto.EventSuperseded, data: relayproto.Superseded{}, closes: true, reason: regSuperseded}) {
		s.stopRegistration(reg, regSuperseded)
	}
}

// stopRegistration removes a registration, releases its count unless it was
// superseded, and reports it closed.
func (s *Server) stopRegistration(reg *registration, reason string) {
	s.ledger.mu.Lock()
	if reg.stopped {
		s.ledger.mu.Unlock()
		return
	}
	reg.stopped = true
	reg.closeReason = reason
	if s.regsByID[reg.id] == reg {
		delete(s.regsByID, reg.id)
	}
	if s.regsByRendezvous[reg.rendezvousID] == reg {
		delete(s.regsByRendezvous, reg.rendezvousID)
	}
	if !reg.superseded {
		s.ledger.endRegistration(reg.user)
	}
	duration := s.clock.Now().Sub(reg.created)
	dials := reg.dialsNotified
	close(reg.done)
	s.ledger.mu.Unlock()
	s.emit(RegistrationClosed{
		RegistrationID: reg.id,
		User:           reg.user,
		KeyID:          reg.keyID,
		RendezvousID:   reg.rendezvousID,
		Client:         reg.client,
		Duration:       duration,
		DialsNotified:  dials,
		CloseReason:    reason,
	})
}

// readLimitedBody reads a request body up to limit bytes.
func readLimitedBody(r *http.Request, limit int) ([]byte, bool, error) {
	if r.Body == nil {
		return nil, false, nil
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, int64(limit)+1))
	if err != nil {
		return nil, false, err
	}
	if len(data) > limit {
		return nil, true, nil
	}
	return data, false, nil
}

// decodeNonce returns the 32 bytes a nonce encodes.
func decodeNonce(nonce string) ([]byte, bool) {
	if !relayproto.ValidNonce(nonce) {
		return nil, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(nonce)
	if err != nil || len(raw) != 32 {
		return nil, false
	}
	return raw, true
}
