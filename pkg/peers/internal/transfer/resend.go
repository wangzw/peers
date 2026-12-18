package transfer

import (
	"sync"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	// resendInitial is the wait before a file message is sent again.
	resendInitial = time.Second
	// resendMax caps that wait.
	resendMax = 30 * time.Second
)

// resendDelay returns the wait before the attempt that follows failed attempt n.
func resendDelay(n int) time.Duration {
	d := resendInitial
	for i := 0; i < n && d < resendMax; i++ {
		d *= 2
	}
	if d > resendMax {
		d = resendMax
	}
	return d
}

// resendStop says why a file message's retries stopped.
type resendStop int

const (
	// resendOK is a successful attempt.
	resendOK resendStop = iota + 1
	// resendBusy is a refusal over a pending-offer cap.
	resendBusy
	// resendDefinite is a refusal the engine does not retry.
	resendDefinite
	// resendBound is the end of the message's lifetime.
	resendBound
	// resendLive is another path ending the transfer first.
	resendLive
)

// sendAttempt is one file message whose retryable failures are retried.
type sendAttempt struct {
	ent   *entry
	peer  string
	fm    *localpb.FileMessage
	msgID string
	// sendMu orders an attempt against a cancel; nil when no order is needed.
	sendMu *sync.Mutex
	// live reports whether another attempt still makes sense; called under e.mu.
	live func() bool
	// bound reports the time after which no attempt starts; called under e.mu.
	bound func() time.Time
	// finish runs once retrying stops, with the outcome that stopped it.
	finish  func(resendStop)
	attempt int
}

// startResend schedules the first retry of a file message whose attempt failed
// with err, when err is retryable.
func (e *Engine) startResend(act *sendAttempt, err error) {
	if classifySend(err) != sendRetryable {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return
	}
	e.scheduleResendLocked(act)
}

// resendTimer is one armed retry, held in the engine's set until it fires or
// its transfer ends.
type resendTimer struct{ t timer }

// scheduleResendLocked arms the next attempt's timer; the caller holds e.mu.
func (e *Engine) scheduleResendLocked(act *sendAttempt) {
	tm := &resendTimer{}
	tm.t = e.clock.afterFunc(resendDelay(act.attempt), func() {
		e.mu.Lock()
		delete(e.resendTimers, tm)
		e.mu.Unlock()
		e.resendAttempt(act)
	})
	act.attempt++
	e.resendTimers[tm] = struct{}{}
	if act.ent != nil {
		act.ent.resendTimers = append(act.ent.resendTimers, tm)
	}
}

// resendAttempt runs one scheduled attempt.
func (e *Engine) resendAttempt(act *sendAttempt) {
	if stop := e.resendStop(act); stop != 0 {
		act.finish(stop)
		return
	}
	if act.sendMu != nil {
		act.sendMu.Lock()
		if stop := e.resendStop(act); stop != 0 {
			act.sendMu.Unlock()
			act.finish(stop)
			return
		}
	}
	err := e.sendFileMessage(e.ctx, act.peer, act.fm, act.msgID)
	if act.sendMu != nil {
		act.sendMu.Unlock()
	}
	switch classifySend(err) {
	case sendOK:
		act.finish(resendOK)
	case sendBusy:
		act.finish(resendBusy)
	case sendDefinite:
		act.finish(resendDefinite)
	default:
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return
		}
		e.scheduleResendLocked(act)
		e.mu.Unlock()
	}
}

// resendStop reports why no more attempts should be made, or zero to try.
func (e *Engine) resendStop(act *sendAttempt) resendStop {
	e.mu.Lock()
	defer e.mu.Unlock()
	switch {
	case e.closed:
		return resendLive
	case !act.live():
		return resendLive
	case !act.bound().IsZero() && !e.clock.now().Before(act.bound()):
		return resendBound
	}
	return 0
}

// resumeBound returns the resume window's end for a transfer's messages.
func resumeBound(ent *entry) time.Time {
	if ent.progress.IsZero() || ent.resumeWindow <= 0 {
		return ent.expires
	}
	return ent.progress.Add(ent.resumeWindow)
}

// offerResend retries one offer message while the offer waits for a decision.
func (e *Engine) offerResend(ent *entry, peer string, fm *localpb.FileMessage, msgID string) *sendAttempt {
	return &sendAttempt{
		ent:    ent,
		peer:   peer,
		fm:     fm,
		msgID:  msgID,
		sendMu: &ent.sendMu,
		live:   func() bool { return ent.state == StateOffered },
		bound:  func() time.Time { return ent.expires },
		finish: func(stop resendStop) {
			e.mu.Lock()
			if e.closed || ent.state != StateOffered {
				e.mu.Unlock()
				return
			}
			switch stop {
			case resendOK:
				e.mu.Unlock()
			case resendBusy:
				ent.reason = "busy"
				ev := e.endLocked(ent, StateDeclined, KindDeclined)
				e.mu.Unlock()
				e.cleanupSource(ent)
				e.enqueueEvent(ev)
			case resendDefinite, resendBound:
				ent.reason = "expired"
				ev := e.endLocked(ent, StateExpired, KindExpired)
				e.mu.Unlock()
				e.cleanupSource(ent)
				e.enqueueEvent(ev)
			default:
				e.mu.Unlock()
			}
		},
	}
}

// acceptResend retries one accept message until the offer's lifetime ends.
func (e *Engine) acceptResend(ent *entry, token []byte, msgID string) *sendAttempt {
	fm := &localpb.FileMessage{OfferId: ent.offerID, Kind: &localpb.FileMessage_Accept{Accept: &localpb.FileAccept{Token: token}}}
	return &sendAttempt{
		ent:   ent,
		peer:  ent.peer,
		fm:    fm,
		msgID: msgID,
		live:  func() bool { return ent.state == StateAccepted },
		bound: func() time.Time { return ent.expires },
		finish: func(stop resendStop) {
			if stop == resendOK || stop == resendLive {
				return
			}
			e.mu.Lock()
			if e.closed || ent.state != StateAccepted {
				e.mu.Unlock()
				return
			}
			ent.reason = "expired"
			ev := e.endLocked(ent, StateExpired, KindExpired)
			part, dir, src, direct := takeResourcesLocked(ent)
			e.mu.Unlock()
			releaseResources(ent, part, dir, src, direct)
			e.enqueueEvent(ev)
		},
	}
}

// declineResend retries the agent's decline while the offer waits for its
// decision; success ends it declined, a definite refusal or the offer's
// lifetime ends it expired.
func (e *Engine) declineResend(ent *entry, reason, note, msgID string) *sendAttempt {
	fm := &localpb.FileMessage{OfferId: ent.offerID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: reason, Note: note}}}
	return &sendAttempt{
		ent:   ent,
		peer:  ent.peer,
		fm:    fm,
		msgID: msgID,
		live:  func() bool { return ent.declinePending && ent.state == StateOffered },
		bound: func() time.Time { return ent.expires },
		finish: func(stop resendStop) {
			e.mu.Lock()
			if e.closed || ent.state != StateOffered || !ent.declinePending {
				e.mu.Unlock()
				return
			}
			ent.declinePending = false
			var ev *Event
			switch stop {
			case resendOK:
				ent.reason = "declined"
				ev = e.endLocked(ent, StateDeclined, 0)
			case resendDefinite:
				ent.reason = "expired"
				ev = e.endLocked(ent, StateExpired, KindExpired)
			}
			e.mu.Unlock()
			e.enqueueEvent(ev)
		},
	}
}

// offerDeclineResend retries a decline the receiver sends for an offer it never
// listed, until the offer's lifetime ends.
func (e *Engine) offerDeclineResend(peer, offerID, reason, note, msgID string, expires time.Time) *sendAttempt {
	fm := &localpb.FileMessage{OfferId: offerID, Kind: &localpb.FileMessage_Decline{Decline: &localpb.FileDecline{Reason: reason, Note: note}}}
	return &sendAttempt{
		peer:   peer,
		fm:     fm,
		msgID:  msgID,
		live:   func() bool { return true },
		bound:  func() time.Time { return expires },
		finish: func(resendStop) {},
	}
}

// contentResend retries one inline content message until the transfer ends.
func (e *Engine) contentResend(ent *entry, fm *localpb.FileMessage, msgID string) *sendAttempt {
	return &sendAttempt{
		ent:    ent,
		peer:   ent.peer,
		fm:     fm,
		msgID:  msgID,
		sendMu: &ent.sendMu,
		live:   func() bool { return ent.state == StateTransferring },
		bound:  func() time.Time { return resumeBound(ent) },
		finish: func(stop resendStop) {
			if stop == resendOK || stop == resendLive || stop == resendBound {
				return
			}
			e.senderFail(ent, "connection_lost")
		},
	}
}

// resultResend retries one result message until the resume window ends.
func (e *Engine) resultResend(ent *entry, fm *localpb.FileMessage, msgID string) *sendAttempt {
	return &sendAttempt{
		ent:    ent,
		peer:   ent.peer,
		fm:     fm,
		msgID:  msgID,
		live:   func() bool { return true },
		bound:  func() time.Time { return resumeBound(ent) },
		finish: func(resendStop) {},
	}
}
