package relay

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/netip"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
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
	countHeld     bool
	closeReason   string
	lastKeepalive time.Time
	dialsNotified int
	refusedAt     map[relayproto.Limit]time.Time
}

// streamEvent is one event queued for a registration stream. dial, when set,
// is the dial whose notification the event carries, so its writer can record
// that the target has seen it.
type streamEvent struct {
	name   string
	data   any
	closes bool
	reason string
	dial   *dial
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
		c.noteRefusal(relayproto.CodeNonceInvalid, "", "", "")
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
		c.noteRefusal(relayproto.CodeNonceInvalid, "", "", "")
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
	live := existing != nil && !existing.stopped
	// Only a registration of the same user passes its count on. Another user's
	// registration has its own count released and the new one adds its own.
	sameUser := live && existing.user == c.user
	limit := c.s.ledger.addRegistration(c.user, sameUser)
	if limit.ok() {
		c.s.regsByID[reg.id] = reg
		c.s.regsByRendezvous[req.RendezvousID] = reg
		reg.countHeld = true
		if live {
			// Mark the old registration superseded in the same critical section,
			// so an end of its stream in the takeover window cannot release a
			// count the new registration now holds.
			existing.superseded = true
			existing.countHeld = false
			if !sameUser {
				c.s.ledger.endRegistration(existing.user)
			}
		}
	}
	c.s.ledger.mu.Unlock()
	if !limit.ok() {
		heartbeat.Stop()
		timeout.Stop()
		c.refuseLedger(limit, req.RendezvousID)
		return
	}

	if err := c.s.writeRegistered(c, reg, cfg.StreamWriteTimeout); err != nil {
		c.s.dropRegistration(reg, existing, sameUser)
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
// written, restores the one it replaced and releases the count it took. Dials
// that found the dropped registration are answered no_answer at once instead of
// waiting for their accept deadline. When a third registration has already
// taken over, the one this registration replaced cannot be restored, so it is
// superseded now rather than left as an orphan.
func (s *Server) dropRegistration(reg, old *registration, sameUser bool) {
	var finished []*dial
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
	if reg.countHeld {
		if restore {
			old.superseded = false
			old.countHeld = true
			if !sameUser {
				// The new registration added its own count and the old one's
				// was released: undo both.
				s.ledger.endRegistration(reg.user)
				s.ledger.addRegistrationCount(old.user)
			}
			// For the same user the single count never left the old
			// registration, so it is now the old registration's again.
		} else {
			s.ledger.endRegistration(reg.user)
		}
		reg.countHeld = false
	}
	if restore && !old.countHeld {
		// The replacement's count was taken by a later registration that has
		// since ended and released it, so the restored registration must take a
		// count again.
		old.superseded = false
		old.countHeld = true
		s.ledger.addRegistrationCount(old.user)
	}
	finished = s.takeWaitingDialsLocked(reg)
	s.ledger.mu.Unlock()
	s.finishDials(finished, dialNoAnswerOutcome, "no_answer")
	if orphan != nil {
		s.supersede(orphan)
	}
}

// takeWaitingDialsLocked ends every dial still waiting on reg whose event the
// stream never wrote, and returns them. A dial whose event reached the stream
// is left for its accept deadline, because the target may still accept it. The
// caller holds ledger.mu.
func (s *Server) takeWaitingDialsLocked(reg *registration) []*dial {
	var out []*dial
	for _, d := range s.dials {
		if d.reg != reg || d.done || d.accepted || d.notified {
			continue
		}
		d.done = true
		s.ledger.release(d.reservation)
		delete(s.dials, d.id)
		// The dial never reached the stream, so it is not a notified dial.
		s.releaseDialCountLocked(reg, d)
		out = append(out, d)
	}
	return out
}

// releaseDialCountLocked drops d's place in reg's notified count, once. A dial
// whose event was queued and then skipped by the stream or ended before the
// stream wrote it must not be reported as notified. The caller holds ledger.mu.
func (s *Server) releaseDialCountLocked(reg *registration, d *dial) {
	if reg == nil || !d.counted {
		return
	}
	d.counted = false
	if reg.dialsNotified > 0 {
		reg.dialsNotified--
	}
}

// finishDials answers dials that never reached forwarding with outcome and
// reports each once with reason.
func (s *Server) finishDials(dials []*dial, outcome dialOutcome, reason string) {
	for _, d := range dials {
		select {
		case d.result <- dialResult{outcome: outcome}:
		default:
		}
		s.emitDialFailed(d, reason)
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
		c.noteRefusal(relayproto.CodeRegistrationNotFound, "", "", "")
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
		heartbeat:     s.timeScale.scale(cfg.HeartbeatInterval),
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
	if reg.countHeld {
		reg.countHeld = false
		s.ledger.endRegistration(reg.user)
	}
	waiting := s.takeWaitingDialsLocked(reg)
	duration := s.clock.Now().Sub(reg.created)
	dials := reg.dialsNotified
	close(reg.done)
	s.ledger.mu.Unlock()
	if reason == regRelayStopping {
		s.finishDials(waiting, dialRelayStoppingOutcome, string(relayproto.ReasonRelayStopping))
	} else {
		s.finishDials(waiting, dialNoAnswerOutcome, "no_answer")
	}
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

// dialOutcome is how a waiting dial request ended.
type dialOutcome int

const (
	dialAcceptedOutcome dialOutcome = iota + 1
	dialDeclinedOutcome
	dialNoAnswerOutcome
	dialAbandonedOutcome
	dialRelayStoppingOutcome
	dialKeyInvalidOutcome
)

// dialResult is delivered to the waiting dialer request.
type dialResult struct {
	outcome     dialOutcome
	dialerToken string
	expiresMS   int64
	endpoints   []relayproto.Endpoint
	address     string
	keyCode     relayproto.Code
}

// dial is one pending or accepted dial.
type dial struct {
	id            string
	rendezvousID  string
	purpose       relayproto.Purpose
	dialerUser    string
	dialerKeyID   string
	dialerKeyHash [32]byte
	targetUser    string
	reg           *registration
	regKeyHash    [32]byte
	client        netip.Addr
	created       time.Time
	expiresAt     time.Time
	dialerTag     string
	reservation   *reservation
	result        chan dialResult
	pairCh        chan struct{}
	pairSignal    chan struct{}
	endCh         chan struct{}

	// guarded by ledger.mu
	done             bool
	accepted         bool
	notified         bool
	counted          bool
	acceptingKeyID   string
	acceptingKeyHash [32]byte
	dialerConn       *relayws.Conn
	targetConn       *relayws.Conn
	dialerClient     netip.Addr
	targetClient     netip.Addr
	arrivals         int
	paired           bool
	failed           bool
	ended            bool
	cancel           context.CancelCauseFunc
}

// endpoints returns the data-plane endpoints this relay offers.
func (s *Server) endpoints() []relayproto.Endpoint {
	return []relayproto.Endpoint{{
		Protocol: relayproto.ProtocolWebSocket,
		URL:      "wss://" + s.config().Address + relayproto.PathConnect,
	}}
}

// randomID returns a fresh 22-character id.
func (s *Server) randomID() (string, error) {
	var raw [16]byte
	if _, err := io.ReadFull(s.rand, raw[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw[:]), nil
}

// handleDials answers POST /v2/dials.
func (c *reqContext) handleDials() {
	body, tooLarge, err := readLimitedBody(c.r, requestBodyLimit)
	if tooLarge {
		c.refuse(relayproto.CodeRequestTooLarge, relayproto.ErrorObject{Message: "the request body is over 4 KiB"})
		return
	}
	if err != nil {
		c.refuse(relayproto.CodeBadRendezvousID, relayproto.ErrorObject{Message: "the body could not be read"})
		return
	}
	var req struct {
		RendezvousID string          `json:"rendezvous_id"`
		Purpose      json.RawMessage `json:"purpose"`
	}
	if err := json.Unmarshal(body, &req); err != nil || !relayproto.ValidRendezvousID(req.RendezvousID) {
		c.noteRefusal(relayproto.CodeBadRendezvousID, "", "", "")
		c.refuse(relayproto.CodeBadRendezvousID, relayproto.ErrorObject{Message: "the rendezvous id is missing or of the wrong form"})
		return
	}
	var purpose relayproto.Purpose
	if len(req.Purpose) == 0 || json.Unmarshal(req.Purpose, &purpose) != nil || !relayproto.ValidPurpose(purpose) {
		c.noteRefusal(relayproto.CodeBadRequest, "", "", "")
		c.refuse(relayproto.CodeBadRequest, relayproto.ErrorObject{Message: "the purpose is missing or is not link or file"})
		return
	}
	cfg := c.s.config()
	id, err := c.s.randomID()
	if err != nil {
		c.refuse(relayproto.CodeBadRequest, relayproto.ErrorObject{Message: "the dial id could not be generated"})
		return
	}

	c.s.ledger.mu.Lock()
	reg := c.s.regsByRendezvous[req.RendezvousID]
	target := ""
	if reg != nil && !reg.stopped {
		target = reg.user
	}
	reservation, ref := c.s.ledger.dial(dialReq{dialer: c.user, rendezvousID: req.RendezvousID, target: target})
	if !ref.ok() {
		if ref.target && reg != nil && !reg.stopped {
			var limit relayproto.Limit
			switch ref.limit {
			case limitRelayedConnections:
				limit = relayproto.LimitRelayedConnections
			case limitQuota:
				limit = relayproto.LimitQuota
			}
			if limit != "" {
				c.s.refuseDialOnRegistrationLocked(reg, limit, dialerTag(c.s.deps.DialerTagKey, c.user, reg.user))
			}
		}
		quotaUser, quota, resets, emit, pending := ref.quotaUser, ref.quota, ref.quotaResetsAt, ref.quotaEmit, ref.quotaPending
		c.s.ledger.mu.Unlock()
		if quotaUser != "" {
			c.s.handleQuotaExhausted(quotaUser, quota, resets, emit, !pending)
		}
		c.refuseLedger(ref, req.RendezvousID)
		return
	}
	d := &dial{
		id:            id,
		rendezvousID:  req.RendezvousID,
		purpose:       purpose,
		dialerUser:    c.user,
		dialerKeyID:   c.keyID,
		dialerKeyHash: c.keyHash,
		targetUser:    target,
		reg:           reg,
		regKeyHash:    reg.keyHash,
		client:        c.cl,
		created:       c.s.clock.Now(),
		expiresAt:     c.s.clock.Now().Add(cfg.AcceptTimeout),
		dialerTag:     dialerTag(c.s.deps.DialerTagKey, c.user, target),
		reservation:   reservation,
		result:        make(chan dialResult, 1),
		pairCh:        make(chan struct{}),
		pairSignal:    make(chan struct{}),
		endCh:         make(chan struct{}),
	}
	c.s.dials[id] = d
	reg.dialsNotified++
	d.counted = true
	c.s.ledger.mu.Unlock()

	afterDialsUnlockTestHook()

	endpoints := c.s.endpoints()
	ev := streamEvent{name: relayproto.EventDial, data: relayproto.Dial{
		DialID:      d.id,
		DialerTag:   d.dialerTag,
		ExpiresInMS: cfg.AcceptTimeout.Milliseconds(),
		Endpoints:   endpoints,
		Purpose:     d.purpose,
	}, dial: d}
	if !reg.send(ev) {
		var ended bool
		c.s.ledger.mu.Lock()
		if !d.done {
			d.done = true
			c.s.ledger.release(d.reservation)
			delete(c.s.dials, d.id)
			// The dial event never reached the stream, so it is not notified.
			c.s.releaseDialCountLocked(reg, d)
			ended = true
		}
		c.s.ledger.mu.Unlock()
		// Only the path that ended the dial reports it, so a dial another path
		// already answered does not get a second DialFailed.
		if ended {
			c.s.emitDialFailed(d, "queue_full")
		}
		res := dialResult{outcome: dialNoAnswerOutcome}
		if !ended {
			// Another path ended the dial and put its outcome in d.result;
			// answer with it so the dialer sees the same reason as the log.
			// Every path that marks the dial done writes exactly once, and the
			// channel holds one value, so this read cannot block.
			res = <-d.result
		}
		c.answerDial(d, res)
		return
	}
	c.waitDial(d, cfg)
}

// waitDial holds the dialer's request open until the dial ends.
func (c *reqContext) waitDial(d *dial, cfg Config) {
	session, running := c.s.sessions.enter(func() {
		_ = http.NewResponseController(c.w).SetWriteDeadline(time.Now())
	})
	if !running {
		if c.s.finishDial(d, dialResult{outcome: dialRelayStoppingOutcome}, true) {
			c.s.emitDialFailed(d, string(relayproto.ReasonRelayStopping))
		}
		c.answerDial(d, dialResult{outcome: dialRelayStoppingOutcome})
		return
	}
	defer c.s.sessions.leave(session)
	timeout := c.s.clock.NewTimer(cfg.AcceptTimeout)
	defer timeout.Stop()
	select {
	case res := <-d.result:
		c.answerDial(d, res)
	case <-timeout.C():
		if c.s.finishDial(d, dialResult{outcome: dialNoAnswerOutcome}, true) {
			c.s.emitDialFailed(d, string(relayproto.CauseNoAnswer))
		}
		c.answerDial(d, <-d.result)
	case <-c.r.Context().Done():
		c.s.abandonDial(d)
	case <-c.s.stopCh:
		if c.s.finishDial(d, dialResult{outcome: dialRelayStoppingOutcome}, true) {
			c.s.emitDialFailed(d, string(relayproto.ReasonRelayStopping))
		}
		c.answerDial(d, <-d.result)
	}
}

// finishDial ends a dial once. It returns false when another path already ended
// it.
func (s *Server) finishDial(d *dial, res dialResult, release bool) bool {
	s.ledger.mu.Lock()
	if d.done {
		s.ledger.mu.Unlock()
		return false
	}
	d.done = true
	if release {
		// A dial that ends before the stream writes it never reaches the
		// target, so its count returns even when the registration ends before
		// the stream dequeues it.
		if !d.notified {
			s.releaseDialCountLocked(d.reg, d)
		}
		s.ledger.release(d.reservation)
		delete(s.dials, d.id)
	}
	s.ledger.mu.Unlock()
	select {
	case d.result <- res:
	default:
	}
	return true
}

// abandonDial drops a dial whose dialer abandoned the request.
func (s *Server) abandonDial(d *dial) {
	if !s.finishDial(d, dialResult{outcome: dialAbandonedOutcome}, true) {
		return
	}
	s.ledger.mu.Lock()
	notified := d.notified
	s.ledger.mu.Unlock()
	if notified && d.reg != nil {
		// The target never saw an unnotified dial, so it is not told the dial
		// was cancelled; the stream drops its queued event and the count.
		d.reg.send(streamEvent{name: relayproto.EventDialCancelled, data: relayproto.DialCancelled{
			DialID: d.id,
			Reason: relayproto.ReasonDialerGone,
		}})
	}
	s.emitDialFailed(d, relayproto.ReasonDialerGone)
}

// answerDial writes the dialer's answer.
func (c *reqContext) answerDial(d *dial, res dialResult) {
	switch res.outcome {
	case dialAcceptedOutcome:
		c.writeJSON(http.StatusOK, relayproto.DialResponse{
			DialID:      d.id,
			Token:       res.dialerToken,
			ExpiresInMS: res.expiresMS,
			Endpoints:   res.endpoints,
			Address:     res.address,
		})
	case dialDeclinedOutcome:
		c.noteDialOutcome(d, dialDeclinedOutcome)
		c.refuse(relayproto.CodeTargetUnavailable, relayproto.ErrorObject{
			Message: "the target declined the dial",
			Cause:   relayproto.CauseDeclined,
		})
	case dialNoAnswerOutcome:
		c.noteDialOutcome(d, dialNoAnswerOutcome)
		c.refuse(relayproto.CodeTargetUnavailable, relayproto.ErrorObject{
			Message: "the target did not answer the dial",
			Cause:   relayproto.CauseNoAnswer,
		})
	case dialRelayStoppingOutcome:
		c.refuse(relayproto.CodeRelayStopping, relayproto.ErrorObject{Message: "the relay is stopping"})
	case dialKeyInvalidOutcome:
		c.refuse(res.keyCode, relayproto.ErrorObject{Message: "a key of the dial is no longer valid"})
	}
}

// noteDialOutcome reports a refused dialer request.
func (c *reqContext) noteDialOutcome(d *dial, outcome dialOutcome) {
	switch outcome {
	case dialDeclinedOutcome:
		c.noteRefusal(relayproto.CodeTargetUnavailable, "", relayproto.CauseDeclined, d.rendezvousID)
	case dialNoAnswerOutcome:
		c.noteRefusal(relayproto.CodeTargetUnavailable, "", relayproto.CauseNoAnswer, d.rendezvousID)
	}
}

// refuseDialOnRegistrationLocked writes dial_refused on a registration at most
// once per minute per limit. The caller holds ledger.mu.
func (s *Server) refuseDialOnRegistrationLocked(reg *registration, limit relayproto.Limit, tag string) {
	now := s.clock.Now()
	if reg.refusedAt == nil {
		reg.refusedAt = map[relayproto.Limit]time.Time{}
	}
	if last, ok := reg.refusedAt[limit]; ok && now.Sub(last) < time.Minute {
		return
	}
	reg.refusedAt[limit] = now
	reg.send(streamEvent{name: relayproto.EventDialRefused, data: relayproto.DialRefused{Limit: limit, DialerTag: tag}})
}

// refuseAcceptDecline answers an accept or decline that names no dial for the
// caller, counting an attempt.
func (c *reqContext) refuseAcceptDecline() {
	c.s.ledger.mu.Lock()
	ref := c.s.ledger.attempt(c.user)
	c.s.ledger.mu.Unlock()
	if !ref.ok() {
		c.refuseLedger(ref, "")
		return
	}
	c.noteRefusal(relayproto.CodeDialNotFound, "", "", "")
	c.refuse(relayproto.CodeDialNotFound, relayproto.ErrorObject{Message: "no such dial for this relay user"})
}

// handleAccept answers POST /v2/dials/{dial_id}/accept.
func (c *reqContext) handleAccept(id string) {
	if _, ok := c.readRequestBody(); !ok {
		return
	}
	cfg := c.s.config()
	now := c.s.clock.Now()
	c.s.ledger.mu.Lock()
	d := c.s.dials[id]
	valid := d != nil && !d.done && !d.accepted && d.targetUser == c.user && now.Before(d.expiresAt)
	if !valid {
		c.s.ledger.mu.Unlock()
		c.refuseAcceptDecline()
		return
	}
	d.done = true
	d.accepted = true
	d.acceptingKeyID = c.keyID
	d.acceptingKeyHash = c.keyHash
	expires := now.Add(cfg.TokenLifetime)
	targetToken := issueToken(c.s.macKey, tokenTarget, d.id, expires, d.targetUser, c.keyID)
	dialerToken := issueToken(c.s.macKey, tokenDialer, d.id, expires, d.dialerUser, d.dialerKeyID)
	c.s.ledger.mu.Unlock()
	go c.s.watchTokenLifetime(d, cfg.TokenLifetime)

	endpoints := c.s.endpoints()
	d.result <- dialResult{
		outcome:     dialAcceptedOutcome,
		dialerToken: dialerToken,
		expiresMS:   cfg.TokenLifetime.Milliseconds(),
		endpoints:   endpoints,
		address:     cfg.Address,
	}
	c.writeJSON(http.StatusOK, relayproto.AcceptResponse{
		Token:       targetToken,
		ExpiresInMS: cfg.TokenLifetime.Milliseconds(),
		Endpoints:   endpoints,
	})
}

// handleDecline answers POST /v2/dials/{dial_id}/decline. The body's reason is
// busy or unsupported_protocol; a missing or other reason reads as busy. The
// dialer is answered declined whatever the reason; the reason itself reaches
// only the relay's log, as the decline reason of the dial failed line.
func (c *reqContext) handleDecline(id string) {
	body, ok := c.readRequestBody()
	if !ok {
		return
	}
	var req relayproto.DeclineRequest
	if len(body) > 0 {
		_ = json.Unmarshal(body, &req)
	}
	reason := req.Reason
	if reason != relayproto.DeclineUnsupportedProtocol {
		reason = relayproto.DeclineBusy
	}
	now := c.s.clock.Now()
	c.s.ledger.mu.Lock()
	d := c.s.dials[id]
	valid := d != nil && !d.done && !d.accepted && d.targetUser == c.user && now.Before(d.expiresAt)
	if !valid {
		c.s.ledger.mu.Unlock()
		c.refuseAcceptDecline()
		return
	}
	d.done = true
	c.s.ledger.release(d.reservation)
	delete(c.s.dials, d.id)
	c.s.ledger.mu.Unlock()
	select {
	case d.result <- dialResult{outcome: dialDeclinedOutcome}:
	default:
	}
	event := c.s.dialFailedEvent(d, string(relayproto.CauseDeclined))
	event.DeclineReason = string(reason)
	c.s.emit(event)
	c.w.Header().Set("Cache-Control", "no-store")
	c.w.WriteHeader(http.StatusNoContent)
}
