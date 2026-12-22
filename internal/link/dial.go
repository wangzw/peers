package link

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// Start makes every peer begin its startup dial: a dialer record begins a redial
// window, and an acceptor record schedules its 3 startup rounds. It creates the
// link record of every peer in the table, returns without waiting for a dial,
// does nothing when called again or after Close, and leaves an already
// established record unchanged.
func (l *Link) Start() {
	l.mu.Lock()
	if l.started || l.closed {
		l.mu.Unlock()
		return
	}
	l.started = true
	l.mu.Unlock()

	// Starting the notifier here delivers up events posted before Start,
	// including one from a connection an inbound handshake established.
	l.notifier.start()

	for _, peer := range l.peers.Peers() {
		switch peer.Role {
		case pairing.RoleAcceptor:
			now := l.clock.Now()
			first := l.randomOffset(l.settings.ReconnectMin() / 2)
			later := l.acceptorLaterOffsets()
			due := acceptorRoundTimes(now, first, later)
			l.mu.Lock()
			rec := l.ensureRecord(peer.Fingerprint, pairing.RoleAcceptor, PhaseWaiting)
			if rec.conn == nil && rec.phase != PhaseEstablished {
				l.beginAcceptorRoundsLocked(rec, due, true)
			}
			l.mu.Unlock()
		case pairing.RoleDialer:
			now := l.clock.Now()
			cfg := l.readWindowConfig()
			l.mu.Lock()
			rec := l.ensureRecord(peer.Fingerprint, pairing.RoleDialer, PhaseDialing)
			if rec.conn == nil && rec.phase != PhaseEstablished {
				l.beginWindowLocked(rec, now, windowStart, cfg)
			}
			l.mu.Unlock()
		}
	}
}

// A failing enumeration only loses the same-network preference, not a reason to
// stop dialing.
func (l *Link) localNetworks() []*net.IPNet {
	f := l.localNets
	if f == nil {
		f = defaultLocalNets
	}
	nets, err := f()
	if err != nil {
		l.logger.Debug("link: cannot enumerate local networks", "error", err)
		return nil
	}
	return nets
}

// startDialLoop starts the dial loop of one record. initial, when not nil, is a
// connection that was already paired and must run before the first backoff,
// even when Drop removed the record or canceled the loop context between
// install and this call. startWithBackoff makes the loop wait one reconnect
// interval before dialing. A loop already running for the same peer is
// canceled first.
func (l *Link) startDialLoop(fp Fingerprint, initial *conn, delivered <-chan struct{}, startWithBackoff bool) {
	l.mu.Lock()
	rec := l.records[fp]
	if rec == nil || l.closed {
		closed := l.closed
		if initial == nil {
			l.mu.Unlock()
			return
		}
		if closed {
			// Close did not collect this connection: its record was lost to Drop,
			// so close it before running it, or a buffered state frame would
			// reach its handler after Close returned. It must not join wg either:
			// Close may already be waiting on it.
			l.mu.Unlock()
			initial.closeAsync(FailConnectionLost)
			l.runConn(initial, delivered)
			return
		}
		// The connection must run even though Drop removed the record: Drop
		// waits for its state handler, so without it Drop blocks forever and
		// every later install of the peer waits on that Drop. No dial loop
		// follows, since the peer is gone.
		l.wg.Add(1)
		l.mu.Unlock()
		go func() {
			defer l.wg.Done()
			l.runConn(initial, delivered)
		}()
		return
	}
	l.startDialLoopLocked(rec, initial, delivered, startWithBackoff)
	l.mu.Unlock()
}

// startDialLoopLocked starts the dial loop of rec; the caller holds l.mu and
// rec is the peer's live record. A loop already running for the record is
// canceled first.
func (l *Link) startDialLoopLocked(rec *record, initial *conn, delivered <-chan struct{}, startWithBackoff bool) {
	if rec.cancelLoop != nil {
		rec.cancelLoop()
	}
	ctx, cancel := context.WithCancel(l.rootCtx)
	rec.cancelLoop = cancel
	rec.loopGen++
	gen := rec.loopGen
	rec.loopExiting = false
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		defer l.clearDialLoop(rec, gen)
		if l.beforeDialLoop != nil {
			l.beforeDialLoop()
		}
		// install accepted the connection, so it must run whatever happened to
		// the record or this loop's context since: Drop waits for its state
		// handler before posting onDown.
		if initial != nil {
			l.runConn(initial, delivered)
			startWithBackoff = true
		}
		l.dialLoop(ctx, rec, gen, startWithBackoff)
	}()
}

// markDialLoopExiting records that gen's dial loop has returned, before it
// clears its cancelLoop, so a window begun meanwhile starts a fresh loop.
func (l *Link) markDialLoopExiting(rec *record, gen uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.records[rec.fp] == rec && rec.loopGen == gen {
		rec.loopExiting = true
	}
}

// clearDialLoop clears rec's cancelLoop when gen still identifies the loop
// that is exiting.
func (l *Link) clearDialLoop(rec *record, gen uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.records[rec.fp] == rec && rec.loopGen == gen {
		rec.cancelLoop = nil
		rec.loopExiting = false
	}
}

type dialOutcome int

const (
	roundEstablished dialOutcome = iota
	roundFailed
	roundRejected
	roundStopped
)

func (l *Link) dialLoop(ctx context.Context, rec *record, gen uint64, startWithBackoff bool) {
	defer l.markDialLoopExiting(rec, gen)
	for {
		if ctx.Err() != nil {
			return
		}

		if !startWithBackoff {
			if !l.roundAllowed(ctx, rec) {
				return
			}
			switch l.dialRound(ctx, rec) {
			case roundRejected, roundStopped:
				return
			}
		}
		startWithBackoff = false

		if !l.waitBackoff(ctx, rec) {
			return
		}
	}
}

// roundAllowed reports whether rec may begin a round: it is the live record
// with no connection installed and its redial window is still open. When the
// window has ended, it moves the record to PhaseStopped and writes the run log.
func (l *Link) roundAllowed(ctx context.Context, rec *record) bool {
	l.mu.Lock()
	if ctx.Err() != nil || l.staleLocked(rec) || rec.phase == PhaseStopped {
		l.mu.Unlock()
		return false
	}
	if rec.windowEnded(l.clock.Now()) {
		info, ok := l.stopLocked(rec, rec.redialUntil)
		l.mu.Unlock()
		if ok {
			l.logStopped(info)
		}
		return false
	}
	l.mu.Unlock()
	return true
}

// roundFailureLocked records a failed round's last failure on rec, posts its
// FailureReport once, and moves the record to PhaseStopped when its redial
// window has ended. A canceled loop records the failure but posts no report and
// does not stop the record. The caller holds l.mu and writes the returned log
// after releasing it. A round that already failed is no longer in progress.
func (l *Link) roundFailureLocked(ctx context.Context, rec *record, roundGen uint64, failure FailReason, peerVersion uint32, report func() FailureReport) (stoppedLog, bool) {
	l.clearRoundProgressLocked(rec, roundGen)
	if !l.recordLiveLocked(rec) {
		return stoppedLog{}, false
	}
	rec.lastFailure = failure
	rec.peerVersion = peerVersion
	if ctx.Err() != nil {
		return stoppedLog{}, false
	}
	built := failureReportLocked(rec)
	if report != nil {
		built = report()
	}
	if rec.role == pairing.RoleAcceptor {
		l.acceptorRoundFailedLocked(rec)
		l.postFailure(rec.fp, built)
		return stoppedLog{}, false
	}
	now := l.clock.Now()
	if rec.windowEnded(now) {
		info, ok := l.stopLocked(rec, now)
		if ok {
			l.postFailure(rec.fp, built)
		}
		return info, ok
	}
	l.postFailure(rec.fp, built)
	return stoppedLog{}, false
}

// staleLocked reports whether this dial loop no longer owns rec: the peer was
// dropped, another connection was installed, or the Link closed. The caller
// must hold l.mu.
func (l *Link) staleLocked(rec *record) bool {
	return l.records[rec.fp] != rec || l.closed || rec.conn != nil
}

// recordLiveLocked reports whether rec still covers the peer with no connection
// installed, so a dial result may update its state. The caller must hold l.mu.
func (l *Link) recordLiveLocked(rec *record) bool {
	return l.records[rec.fp] == rec && rec.conn == nil
}

// dialRound tries the candidates of fp once, in order, until one address
// reaches a TLS connection whose certificate fingerprint is fp and the Hello
// exchange succeeds. On success it runs the connection and returns only after
// the link ended.
func (l *Link) dialRound(ctx context.Context, rec *record) dialOutcome {
	fp := rec.fp
	now := l.clock.Now()

	l.mu.Lock()
	if ctx.Err() != nil || l.staleLocked(rec) {
		l.mu.Unlock()
		return roundRejected
	}
	rec.phase = PhaseDialing
	rec.nextDial = time.Time{}
	inGrace := !rec.graceUntil.IsZero() && now.Before(rec.graceUntil)
	interruptedAt := rec.interruptedAt
	startupTest := rec.startupTest
	rec.roundSeq++
	roundGen := rec.roundSeq
	rec.roundInProgress = true
	rec.redialDuringStartupRound = false
	l.mu.Unlock()
	defer l.clearRoundProgress(rec, roundGen)

	addrs, relationship, last := l.peers.Candidates(fp)
	local := l.localNetworks()
	var candidates []string
	if inGrace {
		candidates = orderCandidatesInGrace(addrs, last, local, l.relayUsable)
	} else {
		candidates = orderCandidates(addrs, last, local)
	}
	var skipped []string
	if startupTest {
		filtered := make([]string, 0, len(candidates))
		for _, addr := range candidates {
			if passesStartupTest(addr, relationship, last, local, l.relayUsable) {
				filtered = append(filtered, addr)
			} else {
				skipped = append(skipped, addr)
			}
		}
		candidates = filtered
	}

	usableRelays := map[string]bool{}
	isTryable := func(addrs []string) bool {
		for _, addr := range addrs {
			if !isRelayAddress(addr) {
				return true
			}
		}
		for _, addr := range addrs {
			relay, _, err := relayaddr.Parse(addr)
			if err != nil {
				continue
			}
			usable, ok := usableRelays[relay]
			if !ok {
				usable = l.relayUsable(relay)
				usableRelays[relay] = usable
			}
			if usable {
				return true
			}
		}
		return false
	}
	var releaseSlot func()
	defer func() {
		if releaseSlot != nil {
			releaseSlot()
		}
	}()
	if isTryable(candidates) {
		var ok bool
		releaseSlot, ok = l.acquireRoundSlot(ctx, rec, now)
		if !ok {
			if l.afterRoundSlotWait != nil {
				l.afterRoundSlotWait()
			}
			return l.roundAbandoned(ctx, rec)
		}
		// The cache only decides whether the round can run; each attempt asks
		// Relays.Usable again at the moment it starts.
		usableRelays = nil
	}

	relayTried := false
	relayAllTargetNotRegistered := true
	relayAllRegisteredBefore := true

	for {
		for _, addr := range candidates {
			if ctx.Err() != nil {
				return roundFailed
			}

			gen := l.dropGeneration(fp)
			tc, id, target, attempt, ok := l.dialCandidate(ctx, rec, fp, addr, interruptedAt, usableRelays)
			if attempt.tried {
				relayTried = true
				// An attempt that got past TLS to the peer proves the target is
				// registered there, so it clears "every relay said not registered"
				// whatever fails afterwards.
				if ok || attempt.failure.Reason != RelayFailTargetNotRegistered {
					relayAllTargetNotRegistered = false
				}
				if !ok && !attempt.registeredBefore {
					relayAllRegisteredBefore = false
				}
			}
			if !ok {
				continue
			}

			l.mu.Lock()
			if l.staleLocked(rec) {
				l.mu.Unlock()
				_ = tc.Close()
				return roundRejected
			}
			rec.phase = PhaseHandshaking
			l.mu.Unlock()

			c, err := l.openClientStream(tc, id, target)
			if err != nil {
				// openClientStream closed the transport; try the next address.
				continue
			}
			c.role = rec.role

			salt, failure, peerVersion, handshakeErr := l.openerHandshake(c)
			if handshakeErr != nil || failure != FailNone {
				c.closeAfterFailedHandshake(failedHandshakeReason(failure))

				if failure == FailNotAPeer {
					acceptor := rec.role == pairing.RoleAcceptor
					l.mu.Lock()
					l.clearRoundProgressLocked(rec, roundGen)
					if l.recordLiveLocked(rec) {
						rec.lastFailure = FailNotAPeer
						if acceptor {
							l.endAcceptorRoundsLocked(rec)
						} else {
							rec.phase = PhaseRejected
							rec.redialUntil = time.Time{}
							rec.windowFor = 0
							rec.graceUntil = time.Time{}
							if ctx.Err() == nil {
								l.postFailure(fp, failureReportLocked(rec))
							}
						}
					}
					l.mu.Unlock()
					if acceptor {
						return roundRejected
					}
					l.auditPeerRejected(fp)
					return roundRejected
				}
				if failure == failOldDialerRoleMismatch {
					// The peer's dialer runs a release that refuses its acceptor's
					// connection; this acceptor's rounds end with nothing recorded.
					l.mu.Lock()
					l.clearRoundProgressLocked(rec, roundGen)
					if l.recordLiveLocked(rec) && rec.role == pairing.RoleAcceptor {
						l.endAcceptorRoundsLocked(rec)
					}
					l.mu.Unlock()
					return roundRejected
				}
				if failure == failDuplicate {
					// A duplicate refusal or a connection closed by the one-link rule
					// records no failure and posts no report; a dialer waits the next
					// wait of its window and an acceptor waits for its next due round.
					l.mu.Lock()
					l.clearRoundProgressLocked(rec, roundGen)
					if l.recordLiveLocked(rec) && rec.role == pairing.RoleAcceptor {
						l.acceptorRoundFailedLocked(rec)
					}
					l.mu.Unlock()
					return roundFailed
				}

				l.mu.Lock()
				info, stopped := l.roundFailureLocked(ctx, rec, roundGen, failure, peerVersion, nil)
				l.mu.Unlock()
				if stopped {
					l.logStopped(info)
					return roundStopped
				}
				return roundFailed
			}

			l.peers.ObserveConnected(fp, addr)
			delivered, ok := l.install(fp, rec.role, c, salt, gen)
			if !ok {
				c.closeAsync(FailConnectionLost)
				return roundRejected
			}
			if releaseSlot != nil {
				releaseSlot()
				releaseSlot = nil
			}
			l.clearRoundProgress(rec, roundGen)
			l.runConn(c, delivered)
			return roundEstablished
		}

		l.mu.Lock()
		if len(skipped) > 0 && rec.roundSeq == roundGen &&
			rec.redialDuringStartupRound && l.recordLiveLocked(rec) {
			rec.redialDuringStartupRound = false
			l.mu.Unlock()
			candidates = skipped
			skipped = nil
			if releaseSlot == nil && isTryable(candidates) {
				var ok bool
				releaseSlot, ok = l.acquireRoundSlot(ctx, rec, now)
				if !ok {
					return l.roundAbandoned(ctx, rec)
				}
				usableRelays = nil
			}
			continue
		}
		info, stopped := l.roundFailureLocked(ctx, rec, roundGen, FailUnreachable, 0, func() FailureReport {
			report := failureReportLocked(rec)
			report.NotRegisteredOnly = relayTried && relayAllTargetNotRegistered &&
				relayAllRegisteredBefore && !interruptedAt.IsZero()
			return report
		})
		l.mu.Unlock()
		if stopped {
			l.logStopped(info)
			return roundStopped
		}
		return roundFailed
	}
}

// relayUsable is called outside Link.mu.
func (l *Link) relayUsable(relay string) bool {
	return l.relays != nil && l.relays.Usable(relay)
}

// clearRoundProgressLocked clears rec's in-round mark when gen still identifies
// that round. The caller holds l.mu.
func (l *Link) clearRoundProgressLocked(rec *record, gen uint64) {
	if rec.roundSeq == gen {
		rec.roundInProgress = false
		rec.redialDuringStartupRound = false
	}
}

// clearRoundProgress clears rec's in-round mark when gen still identifies that
// round.
func (l *Link) clearRoundProgress(rec *record, gen uint64) {
	l.mu.Lock()
	l.clearRoundProgressLocked(rec, gen)
	l.mu.Unlock()
}

// relayAttempt records what one candidate attempt reported about a relay.
type relayAttempt struct {
	// tried reports that the round attempted a relay.
	tried bool
	// failure is the outcome recorded for that relay.
	failure RelayFailure
	// registeredBefore reports that the relay's registration began before the
	// record's interruption time.
	registeredBefore bool
}

// dialCandidate makes one attempt at addr and returns the TLS connection, the
// peer identity and the gRPC target: the relay's canonical host:port for a
// relayed attempt, addr for a direct one. A relay attempt records its outcome
// in LastRelayFailure and reports it in the returned relayAttempt; a direct
// attempt or a skipped relay changes nothing.
func (l *Link) dialCandidate(ctx context.Context, rec *record, fp Fingerprint, addr string, interruptedAt time.Time, usableRelays map[string]bool) (*tls.Conn, peerIdentity, string, relayAttempt, bool) {
	check := func(presented Fingerprint) bool { return presented == fp }

	if !isRelayAddress(addr) {
		tc, id, err := l.dialTLS(ctx, addr, check)
		if err != nil {
			return nil, peerIdentity{}, "", relayAttempt{}, false
		}
		return tc, id, addr, relayAttempt{}, true
	}

	relay, rendezvous, err := relayaddr.Parse(addr)
	if err != nil {
		return nil, peerIdentity{}, "", relayAttempt{}, false
	}
	usable := false
	if usableRelays != nil {
		var cached bool
		usable, cached = usableRelays[relay]
		if !cached {
			usable = l.relayUsable(relay)
		}
	} else {
		usable = l.relayUsable(relay)
	}
	if !usable {
		return nil, peerIdentity{}, "", relayAttempt{}, false
	}
	tc, id, err := l.dialRelayTLS(ctx, relay, rendezvous, relayclient.PurposeLink, check)
	if err != nil {
		failure := relayAttemptFailure(relay, err)
		l.setLastRelayFailure(rec, failure)
		// A refusal for this side's relay resources may be caused by an
		// established file-transfer connection holding a relay slot; close the
		// newest one through this relay before the next round so the link can
		// rejoin.
		if failure.Reason == RelayFailUserLimit || relayRefusalFreesFileConn(err) {
			l.closeNewestDataConnThrough(relay)
		}
		since := l.relays.RegisteredSince(relay)
		return nil, peerIdentity{}, "", relayAttempt{
			tried:            true,
			failure:          failure,
			registeredBefore: !since.IsZero() && since.Before(interruptedAt),
		}, false
	}
	l.setLastRelayFailure(rec, RelayFailure{})
	return tc, id, relay, relayAttempt{tried: true}, true
}

// relayAttemptFailure maps a failed relay attempt to the outcome recorded in
// LastRelayFailure.
func relayAttemptFailure(relay string, err error) RelayFailure {
	var mismatch *identityMismatchError
	if errors.As(err, &mismatch) {
		return RelayFailure{Reason: RelayFailWrongEndpoint, Relay: relay}
	}
	var relayErr *relayclient.Error
	if errors.As(err, &relayErr) {
		switch relayErr.Reason {
		case relayclient.TargetNotRegistered:
			return RelayFailure{Reason: RelayFailTargetNotRegistered, Relay: relay}
		case relayclient.UserLimit:
			return RelayFailure{Reason: RelayFailUserLimit, Relay: relay, Limit: relayErr.LimitName(), LimitValue: relayErr.LimitValue, DialWaitUntil: relayErr.DialWaitUntil}
		case relayclient.CannotJoin:
			return RelayFailure{Reason: RelayFailCannotJoin, Relay: relay}
		case relayclient.RelayFull:
			return RelayFailure{Reason: RelayFailRelayFull, Relay: relay}
		case relayclient.QuotaExhausted:
			return RelayFailure{Reason: RelayFailQuotaExhausted, Relay: relay, Until: relayErr.ResetsAt, DialWaitUntil: relayErr.DialWaitUntil}
		}
	}
	return RelayFailure{}
}

// It reports false when the loop must exit.
func (l *Link) waitBackoff(ctx context.Context, rec *record) bool {
	// The interval bounds are read for every wait, so a configuration change
	// applies to the next one.
	min := l.settings.ReconnectMin()
	max := l.settings.ReconnectMax()
	// The offset is drawn before the lock: the random source may block.
	var raw uint64
	if l.offset == nil {
		raw = l.randomUint64()
	}

	l.mu.Lock()
	// A probe replacing the connection decided the outcome of this loop: on
	// success the new connection makes the loop stale, and on failure clearing
	// the mark lets the loop back off below.
	for rec.replacing {
		if l.staleLocked(rec) {
			l.mu.Unlock()
			return false
		}
		done := rec.replaceDone
		l.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return false
		}
		l.mu.Lock()
	}
	if l.staleLocked(rec) {
		// A new connection took over while this loop was finishing; it must not
		// overwrite the state of an established link with a backoff.
		l.mu.Unlock()
		return false
	}
	if ctx.Err() != nil {
		l.mu.Unlock()
		return false
	}

	now := l.clock.Now()
	if rec.windowEnded(now) {
		info, ok := l.stopLocked(rec, rec.redialUntil)
		l.mu.Unlock()
		if ok {
			l.logStopped(info)
		}
		return false
	}
	var interval time.Duration
	switch {
	case rec.interrupted:
		// The first wait after an interruption is only an offset.
		rec.interrupted = false
	case !rec.graceUntil.IsZero() && now.Before(rec.graceUntil):
		interval = min
	default:
		interval = backoffDelay(rec.backoffStep, min, max)
		rec.backoffStep++
	}
	bound := interval / 2
	if interval == 0 {
		bound = min / 2
	}
	var offset time.Duration
	if bound > 0 {
		if l.offset != nil {
			offset = l.offset(bound)
		} else {
			offset = time.Duration(raw % uint64(bound))
		}
	}
	delay := interval + offset
	wakeAt := now.Add(delay)
	atWindowEnd := false
	if rec.role == pairing.RoleDialer && !rec.redialUntil.IsZero() && !wakeAt.Before(rec.redialUntil) {
		// No round starts at or after the window's end; the wait ends with it.
		wakeAt = rec.redialUntil
		delay = wakeAt.Sub(now)
		atWindowEnd = true
	}

	// Arm the timer before publishing the backoff: an observer that sees
	// PhaseBackoff may advance the clock to NextDial at once, and a timer armed
	// after the unlock would wait for an advance that never comes.
	signal := make(chan struct{})
	var once sync.Once
	stop := l.clock.AfterFunc(delay, func() {
		once.Do(func() { close(signal) })
	})
	rec.phase = PhaseBackoff
	rec.nextDial = wakeAt
	l.mu.Unlock()

	select {
	case <-signal:
		if atWindowEnd {
			l.mu.Lock()
			if l.staleLocked(rec) || (rec.phase != PhaseBackoff && rec.phase != PhaseHandshaking) {
				l.mu.Unlock()
				return false
			}
			if !rec.windowEnded(l.clock.Now()) {
				l.mu.Unlock()
				return true
			}
			info, ok := l.stopLocked(rec, rec.redialUntil)
			l.mu.Unlock()
			if ok {
				l.logStopped(info)
			}
			return false
		}
	case <-rec.kick:
	case <-ctx.Done():
		if stop != nil {
			stop()
		}
		return false
	}
	if stop != nil {
		stop()
	}
	return ctx.Err() == nil
}
