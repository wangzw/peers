package transfer

import "time"

// clock supplies the engine's time and timers; tests replace it.
type clock interface {
	now() time.Time
	afterFunc(d time.Duration, f func()) timer
}

// timer is one scheduled callback.
type timer interface {
	stop()
}

// realClock is the system clock.
type realClock struct{}

func (realClock) now() time.Time { return time.Now() }

func (realClock) afterFunc(d time.Duration, f func()) timer {
	return realTimer{t: time.AfterFunc(d, f)}
}

// realTimer is a time.Timer.
type realTimer struct{ t *time.Timer }

func (t realTimer) stop() { t.t.Stop() }

// armOfferBoundLocked schedules the entry's offer lifetime; the caller holds
// e.mu.
func (e *Engine) armOfferBoundLocked(ent *entry) {
	e.stopOfferBoundLocked(ent)
	if ent.expires.IsZero() {
		return
	}
	d := ent.expires.Sub(e.clock.now())
	if d < 0 {
		d = 0
	}
	ent.offerTimer = e.clock.afterFunc(d, func() { e.offerExpired(ent) })
}

// stopOfferBoundLocked stops the entry's offer lifetime; the caller holds e.mu.
func (e *Engine) stopOfferBoundLocked(ent *entry) {
	if ent.offerTimer != nil {
		ent.offerTimer.stop()
		ent.offerTimer = nil
	}
}

// armResumeBoundLocked schedules the entry's resume window from its progress;
// the caller holds e.mu.
func (e *Engine) armResumeBoundLocked(ent *entry) {
	if ent.resumeTimer != nil {
		ent.resumeTimer.stop()
		ent.resumeTimer = nil
	}
	if ent.resumeWindow <= 0 || ent.progress.IsZero() {
		return
	}
	d := ent.progress.Add(ent.resumeWindow).Sub(e.clock.now())
	if d < 0 {
		d = 0
	}
	ent.resumeTimer = e.clock.afterFunc(d, func() { e.resumeExpired(ent) })
}

// markProgressLocked records verified progress and restarts the resume window
// and the open stream's stall window; the caller holds e.mu.
func (e *Engine) markProgressLocked(ent *entry) {
	ent.progress = e.clock.now()
	if ent.directFull {
		if ent.resumeTimer != nil {
			ent.resumeTimer.stop()
			ent.resumeTimer = nil
		}
	} else {
		e.armResumeBoundLocked(ent)
	}
	if ent.conn != nil {
		e.armStallLocked(ent)
	}
}

// armTotalBoundLocked schedules an accepted transfer's total lifetime; the
// caller holds e.mu.
func (e *Engine) armTotalBoundLocked(ent *entry) {
	if ent.totalTimer != nil {
		ent.totalTimer.stop()
		ent.totalTimer = nil
	}
	if ent.delivery != deliveryChannel || ent.resumeWindow <= 0 {
		return
	}
	seconds := time.Duration(uint64(ent.size)/BlockSize) * time.Second
	d := seconds + ent.resumeWindow
	if d < 0 {
		d = 0
	}
	ent.totalTimer = e.clock.afterFunc(d, func() { e.totalExpired(ent) })
}

// stopTimersLocked stops every timer an entry holds; the caller holds e.mu.
func (e *Engine) stopTimersLocked(ent *entry) {
	e.stopOfferBoundLocked(ent)
	if ent.resumeTimer != nil {
		ent.resumeTimer.stop()
		ent.resumeTimer = nil
	}
	if ent.totalTimer != nil {
		ent.totalTimer.stop()
		ent.totalTimer = nil
	}
	if ent.channelTimer != nil {
		ent.channelTimer.stop()
		ent.channelTimer = nil
	}
	if ent.conn != nil {
		e.stopConnTimersLocked(ent.conn)
	}
	for _, tm := range ent.resendTimers {
		tm.t.stop()
		delete(e.resendTimers, tm)
	}
	ent.resendTimers = nil
}

// offerExpired ends a waiting offer when its lifetime passes.
func (e *Engine) offerExpired(ent *entry) {
	var peer, offerID string
	var decline bool
	var part *Part
	var dir *ReceiveDir
	var src *Source
	var direct *directState

	e.mu.Lock()
	ent.offerTimer = nil
	if e.closed || (ent.state != StateHashing && ent.state != StateOffered) {
		e.mu.Unlock()
		return
	}
	if ent.deciding {
		// The agent's decision is being delivered; its own bound ends the offer.
		e.mu.Unlock()
		return
	}
	ent.reason = "expired"
	if ent.incoming {
		peer, offerID, decline = ent.peer, ent.offerID, true
	}
	ev := e.endLocked(ent, StateExpired, KindExpired)
	part, dir, src, direct = takeResourcesLocked(ent)
	e.mu.Unlock()

	releaseResources(ent, part, dir, src, direct)
	e.enqueueEvent(ev)
	if decline {
		e.sendDecline(peer, offerID, "expired", "")
	}
}

// resumeExpired ends a transfer whose resume window passed without verified
// progress: an issued token nobody presented expires, and an accepted transfer
// fails as connection_lost.
func (e *Engine) resumeExpired(ent *entry) {
	var peer, offerID, outcome, reason, msgID string
	var part *Part
	var dir *ReceiveDir
	var src *Source
	var direct *directState
	var ev *Event
	var directOutcome bool
	var directWait chan struct{}

	e.mu.Lock()
	ent.resumeTimer = nil
	if e.closed || ent.state.terminal() || ent.publishing || ent.directFull {
		e.mu.Unlock()
		return
	}
	ent.resultMsgID = randomUUID()
	msgID = ent.resultMsgID
	peer, offerID = ent.peer, ent.offerID
	switch {
	case ent.incoming && ent.state == StateAccepted:
		// A token nobody presented expires.
		ent.reason = "expired"
		outcome, reason = "expired", "expired"
		ev = e.endLocked(ent, StateExpired, KindExpired)
	case !ent.incoming && ent.state == StateAccepted && ent.delivery == deliveryChannel:
		// An accepted channel transfer with no Ready yet expires.
		ent.reason = "expired"
		outcome, reason = "expired", "expired"
		ev = e.endLocked(ent, StateExpired, KindExpired)
	default:
		outcome, reason = "failed", "connection_lost"
		ev = e.failLocked(ent, "connection_lost", KindFailed)
	}
	directOutcome = ent.incoming && (ent.pathWon == "direct" || ent.directAckSent)
	directWait = ent.directAckDone
	part, dir, src, direct = takeResourcesLocked(ent)
	e.mu.Unlock()

	releaseResources(ent, part, dir, src, nil)
	directOutcome = e.directOutcomeAfterAck(ent, ent.incoming, directWait, directOutcome)
	if directOutcome {
		sendDirectOutcome(direct, outcome, reason, 0)
	}
	e.enqueueEvent(ev)
	e.sendResult(ent, peer, offerID, outcome, reason, 0, false, msgID)
	closeDirectState(direct)
}

// totalExpired ends an accepted transfer whose total lifetime passed.
func (e *Engine) totalExpired(ent *entry) {
	var peer, offerID, msgID string
	var part *Part
	var dir *ReceiveDir
	var src *Source
	var direct *directState
	var directOutcome bool
	var directWait chan struct{}

	e.mu.Lock()
	ent.totalTimer = nil
	if e.closed || ent.state.terminal() || ent.publishing {
		e.mu.Unlock()
		return
	}
	ent.resultMsgID = randomUUID()
	msgID = ent.resultMsgID
	peer, offerID = ent.peer, ent.offerID
	ev := e.failLocked(ent, "connection_lost", KindFailed)
	directOutcome = ent.incoming && (ent.pathWon == "direct" || ent.directAckSent)
	directWait = ent.directAckDone
	part, dir, src, direct = takeResourcesLocked(ent)
	e.mu.Unlock()

	releaseResources(ent, part, dir, src, nil)
	directOutcome = e.directOutcomeAfterAck(ent, ent.incoming, directWait, directOutcome)
	if directOutcome {
		sendDirectOutcome(direct, "failed", "connection_lost", 0)
	}
	e.enqueueEvent(ev)
	e.sendResult(ent, peer, offerID, "failed", "connection_lost", 0, false, msgID)
	closeDirectState(direct)
}
