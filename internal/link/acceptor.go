package link

import (
	"context"
	"sync"
	"time"
)

// acceptorRoundCount is the number of rounds of an acceptor's startup dial or
// of Redial.
const acceptorRoundCount = 3

const (
	// acceptorSecondRoundDelay is when the second round is due after Start or
	// after the Redial call.
	acceptorSecondRoundDelay = 30 * time.Second
	// acceptorThirdRoundDelay is when the third round is due after Start or
	// after the Redial call.
	acceptorThirdRoundDelay = 2 * time.Minute
	// acceptorLaterOffsetBound bounds the random offset added to the second and
	// third rounds.
	acceptorLaterOffsetBound = 15 * time.Second
)

// acceptorRoundTimes returns the three due times of an acceptor's rounds.
// first is the offset added to the first round; later are the offsets added to
// the second and third rounds. The second and third round times and their
// offsets are scaled by the test-environment wait divisor; first is not.
func acceptorRoundTimes(now time.Time, first time.Duration, later [2]time.Duration) [3]time.Time {
	return [3]time.Time{
		now.Add(first),
		now.Add(acceptorRoundScale(acceptorSecondRoundDelay) + later[0]),
		now.Add(acceptorRoundScale(acceptorThirdRoundDelay) + later[1]),
	}
}

// acceptorLaterOffsets draws the offsets of an acceptor round's second and
// third rounds from [0, 15s), scaled by the test-environment wait divisor.
func (l *Link) acceptorLaterOffsets() [2]time.Duration {
	bound := acceptorRoundScale(acceptorLaterOffsetBound)
	return [2]time.Duration{l.randomOffset(bound), l.randomOffset(bound)}
}

// beginAcceptorRoundsLocked sets rec's acceptor round schedule and starts its
// rounds loop. due holds the due times of the 3 rounds; startupTest tells
// whether they apply the startup test. The caller holds l.mu.
func (l *Link) beginAcceptorRoundsLocked(rec *record, due [3]time.Time, startupTest bool) {
	rec.acceptorActive = true
	rec.acceptorNext = 0
	rec.acceptorDue = due
	rec.startupTest = startupTest
	rec.nextDial = time.Time{}
	rec.phase = PhaseDialing
	if l.records[rec.fp] == rec && !l.closed && rec.conn == nil {
		l.startAcceptorLoopLocked(rec)
	}
}

// startAcceptorLoopLocked starts rec's acceptor rounds loop. A loop already
// running for the record is canceled first. The caller holds l.mu.
func (l *Link) startAcceptorLoopLocked(rec *record) {
	if rec.cancelLoop != nil {
		rec.cancelLoop()
	}
	ctx, cancel := context.WithCancel(l.rootCtx)
	rec.cancelLoop = cancel
	rec.loopGen++
	gen := rec.loopGen
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		defer l.clearDialLoop(rec, gen)
		l.acceptorLoop(ctx, rec, gen)
	}()
}

// acceptorLoop runs the scheduled rounds of an acceptor record: it waits for
// each due time, runs one round through dialRound, and either waits in backoff
// for the next due round or leaves the record waiting when the rounds are used
// up. A round in progress at a Redial call counts as the first round of the
// restarted schedule and is not doubled.
func (l *Link) acceptorLoop(ctx context.Context, rec *record, gen uint64) {
	for {
		if ctx.Err() != nil {
			return
		}
		l.mu.Lock()
		if !l.acceptorLoopLiveLocked(rec, gen) {
			l.mu.Unlock()
			return
		}
		if rec.acceptorNext >= acceptorRoundCount {
			l.endAcceptorRoundsLocked(rec)
			l.mu.Unlock()
			return
		}
		due := rec.acceptorDue[rec.acceptorNext]
		l.mu.Unlock()

		if !l.waitAcceptorDue(ctx, due) {
			return
		}

		l.mu.Lock()
		if !l.acceptorLoopLiveLocked(rec, gen) {
			l.mu.Unlock()
			return
		}
		rec.acceptorNext++
		rec.phase = PhaseDialing
		rec.nextDial = time.Time{}
		l.mu.Unlock()

		outcome := l.dialRound(ctx, rec)

		l.mu.Lock()
		if !l.acceptorLoopLiveLocked(rec, gen) {
			l.mu.Unlock()
			return
		}
		switch outcome {
		case roundEstablished:
			l.mu.Unlock()
			return
		case roundRejected, roundStopped:
			if rec.conn == nil && rec.phase != PhaseEstablished {
				l.endAcceptorRoundsLocked(rec)
			}
			l.mu.Unlock()
			return
		}
		if ctx.Err() != nil {
			l.mu.Unlock()
			return
		}
		if !rec.acceptorActive {
			l.mu.Unlock()
			return
		}
		if rec.phase != PhaseBackoff && rec.phase != PhaseWaiting {
			l.acceptorRoundFailedLocked(rec)
		}
		if !rec.acceptorActive || rec.conn != nil || rec.phase == PhaseEstablished {
			l.mu.Unlock()
			return
		}
		l.mu.Unlock()
	}
}

// acceptorLoopLiveLocked reports whether the acceptor rounds loop identified by
// gen still owns rec with no connection installed. The caller holds l.mu.
func (l *Link) acceptorLoopLiveLocked(rec *record, gen uint64) bool {
	return !l.closed && l.records[rec.fp] == rec && rec.loopGen == gen &&
		rec.conn == nil && rec.phase != PhaseEstablished && rec.acceptorActive
}

// waitAcceptorDue waits until due or until ctx ends. It reports false when ctx
// ended before due.
func (l *Link) waitAcceptorDue(ctx context.Context, due time.Time) bool {
	if ctx.Err() != nil {
		return false
	}
	delay := due.Sub(l.clock.Now())
	if delay <= 0 {
		return true
	}
	signal := make(chan struct{})
	var once sync.Once
	stop := l.clock.AfterFunc(delay, func() {
		once.Do(func() { close(signal) })
	})
	select {
	case <-signal:
	case <-ctx.Done():
	}
	if stop != nil {
		stop()
	}
	return ctx.Err() == nil
}

// acceptorRoundFailedLocked moves an acceptor record after a failed round:
// backoff until the next due round while rounds remain, and waiting once the
// rounds are used up. The caller holds l.mu.
func (l *Link) acceptorRoundFailedLocked(rec *record) {
	if rec.acceptorActive && rec.acceptorNext < acceptorRoundCount {
		rec.phase = PhaseBackoff
		rec.nextDial = rec.acceptorDue[rec.acceptorNext]
		return
	}
	l.endAcceptorRoundsLocked(rec)
}

// endAcceptorRoundsLocked ends an acceptor record's remaining rounds and leaves
// it waiting. The caller holds l.mu.
func (l *Link) endAcceptorRoundsLocked(rec *record) {
	rec.acceptorActive = false
	rec.acceptorNext = 0
	rec.acceptorDue = [3]time.Time{}
	rec.startupTest = false
	rec.phase = PhaseWaiting
	rec.nextDial = time.Time{}
}

// clearAcceptorRoundsLocked forgets an acceptor record's remaining rounds and
// cancels its rounds loop; install and teardown call it. The caller holds l.mu.
func (l *Link) clearAcceptorRoundsLocked(rec *record) {
	rec.acceptorActive = false
	rec.acceptorNext = 0
	rec.acceptorDue = [3]time.Time{}
	rec.startupTest = false
	rec.nextDial = time.Time{}
	if rec.cancelLoop != nil {
		rec.cancelLoop()
		rec.cancelLoop = nil
	}
}
